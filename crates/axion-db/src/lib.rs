//! Replicated KV state machine (`axion-db`) combining `axion-consensus` and `axion-storage`.

use axion_consensus::{NodeId, RaftConfig, RaftMessage, RaftNode};
use axion_hal::{Environment, IoError, IoResult};
use axion_storage::{BatchOp, RowStore, StorageEngine, WriteBatch};

const CMD_PUT: u8 = 1;
const CMD_DELETE: u8 = 2;
const CMD_BATCH: u8 = 3;
const CMD_TXN_PREPARE: u8 = 4;
const CMD_TXN_COMMIT: u8 = 5;
const CMD_TXN_ABORT: u8 = 6;
const CMD_DELETE_RANGE: u8 = 7;
const INTERNAL_TXN_PREFIX: &[u8] = b"\x00axion:txn:";

fn txn_pending_key(txn_id: u64) -> Vec<u8> {
    let mut key = Vec::with_capacity(INTERNAL_TXN_PREFIX.len() + 1 + 8);
    key.extend_from_slice(INTERNAL_TXN_PREFIX);
    key.push(b'p');
    key.extend_from_slice(&txn_id.to_be_bytes());
    key
}

fn txn_finished_key(txn_id: u64) -> Vec<u8> {
    let mut key = Vec::with_capacity(INTERNAL_TXN_PREFIX.len() + 1 + 8);
    key.extend_from_slice(INTERNAL_TXN_PREFIX);
    key.push(b'f');
    key.extend_from_slice(&txn_id.to_be_bytes());
    key
}

fn is_internal_key(key: &[u8]) -> bool {
    key.starts_with(INTERNAL_TXN_PREFIX)
}

fn prefix_bounds(prefix: &[u8]) -> (Vec<u8>, Vec<u8>) {
    let mut end = prefix.to_vec();
    for i in (0..end.len()).rev() {
        if end[i] < 0xFF {
            end[i] += 1;
            end.truncate(i + 1);
            return (prefix.to_vec(), end);
        }
    }
    end.push(0xFF);
    (prefix.to_vec(), end)
}

fn encode_write_batch(batch: &WriteBatch) -> IoResult<Vec<u8>> {
    let mut buf = Vec::new();
    encode_batch_body(&mut buf, batch)?;
    Ok(buf)
}

fn decode_write_batch(bytes: &[u8]) -> IoResult<WriteBatch> {
    let mut pos = 0usize;
    let batch = decode_batch_body(bytes, &mut pos)?;
    if pos != bytes.len() {
        return Err(IoError::InvalidInput(
            "trailing bytes in staged transaction batch".to_string(),
        ));
    }
    Ok(batch)
}

/// Replicated KV mutation command serialized into Raft log entries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KvCommand {
    Put {
        key: Vec<u8>,
        value: Vec<u8>,
    },
    Delete {
        key: Vec<u8>,
    },
    Batch(WriteBatch),
    /// First phase of a cross-shard 2PC transaction: stage writes without applying them.
    TxnPrepare {
        txn_id: u64,
        batch: WriteBatch,
    },
    TxnCommit {
        txn_id: u64,
    },
    TxnAbort {
        txn_id: u64,
    },
}

fn encode_batch_body(buf: &mut Vec<u8>, batch: &WriteBatch) -> IoResult<()> {
    let count = u32::try_from(batch.len())
        .map_err(|_| IoError::InvalidInput("batch too large".to_string()))?;
    buf.extend_from_slice(&count.to_le_bytes());
    for op in batch.ops() {
        match op {
            BatchOp::Put { key, value } => {
                buf.push(CMD_PUT);
                encode_bytes(buf, key)?;
                encode_bytes(buf, value)?;
            }
            BatchOp::Delete { key } => {
                buf.push(CMD_DELETE);
                encode_bytes(buf, key)?;
            }
            BatchOp::DeleteRange { start, end } => {
                buf.push(CMD_DELETE_RANGE);
                encode_bytes(buf, start)?;
                encode_bytes(buf, end)?;
            }
        }
    }
    Ok(())
}

fn decode_batch_body(bytes: &[u8], pos: &mut usize) -> IoResult<WriteBatch> {
    let count = read_u32(bytes, pos)? as usize;
    let mut batch = WriteBatch::new();
    for _ in 0..count {
        let op_tag = read_u8(bytes, pos)?;
        match op_tag {
            CMD_PUT => {
                let k = read_bytes(bytes, pos)?;
                let v = read_bytes(bytes, pos)?;
                batch.put(k, v);
            }
            CMD_DELETE => {
                let k = read_bytes(bytes, pos)?;
                batch.delete(k);
            }
            CMD_DELETE_RANGE => {
                let start = read_bytes(bytes, pos)?;
                let end = read_bytes(bytes, pos)?;
                batch.delete_range(start, end);
            }
            other => {
                return Err(IoError::InvalidInput(format!(
                    "unknown batch op tag: {other}"
                )))
            }
        }
    }
    Ok(batch)
}

impl KvCommand {
    pub fn encode(&self) -> IoResult<Vec<u8>> {
        let mut buf = Vec::with_capacity(32);
        match self {
            KvCommand::Put { key, value } => {
                buf.push(CMD_PUT);
                encode_bytes(&mut buf, key)?;
                encode_bytes(&mut buf, value)?;
            }
            KvCommand::Delete { key } => {
                buf.push(CMD_DELETE);
                encode_bytes(&mut buf, key)?;
            }
            KvCommand::Batch(batch) => {
                if batch.is_empty() {
                    return Err(IoError::InvalidInput(
                        "empty KvCommand::Batch cannot be encoded".to_string(),
                    ));
                }
                buf.push(CMD_BATCH);
                encode_batch_body(&mut buf, batch)?;
            }
            KvCommand::TxnPrepare { txn_id, batch } => {
                if batch.is_empty() {
                    return Err(IoError::InvalidInput(
                        "empty TxnPrepare batch cannot be encoded".to_string(),
                    ));
                }
                buf.push(CMD_TXN_PREPARE);
                buf.extend_from_slice(&txn_id.to_le_bytes());
                encode_batch_body(&mut buf, batch)?;
            }
            KvCommand::TxnCommit { txn_id } => {
                buf.push(CMD_TXN_COMMIT);
                buf.extend_from_slice(&txn_id.to_le_bytes());
            }
            KvCommand::TxnAbort { txn_id } => {
                buf.push(CMD_TXN_ABORT);
                buf.extend_from_slice(&txn_id.to_le_bytes());
            }
        }
        Ok(buf)
    }

    pub fn decode(bytes: &[u8]) -> IoResult<Self> {
        let mut pos = 0usize;
        let tag = read_u8(bytes, &mut pos)?;
        let cmd = match tag {
            CMD_PUT => {
                let key = read_bytes(bytes, &mut pos)?;
                let value = read_bytes(bytes, &mut pos)?;
                KvCommand::Put { key, value }
            }
            CMD_DELETE => {
                let key = read_bytes(bytes, &mut pos)?;
                KvCommand::Delete { key }
            }
            CMD_BATCH => KvCommand::Batch(decode_batch_body(bytes, &mut pos)?),
            CMD_TXN_PREPARE => {
                let txn_id = read_u64(bytes, &mut pos)?;
                let batch = decode_batch_body(bytes, &mut pos)?;
                if batch.is_empty() {
                    return Err(IoError::InvalidInput(
                        "empty TxnPrepare batch".to_string(),
                    ));
                }
                KvCommand::TxnPrepare { txn_id, batch }
            }
            CMD_TXN_COMMIT => KvCommand::TxnCommit {
                txn_id: read_u64(bytes, &mut pos)?,
            },
            CMD_TXN_ABORT => KvCommand::TxnAbort {
                txn_id: read_u64(bytes, &mut pos)?,
            },
            other => {
                return Err(IoError::InvalidInput(format!(
                    "unknown KvCommand tag: {other}"
                )))
            }
        };
        if pos != bytes.len() {
            return Err(IoError::InvalidInput(
                "trailing bytes in KvCommand".to_string(),
            ));
        }
        Ok(cmd)
    }
}

fn read_u64(bytes: &[u8], pos: &mut usize) -> IoResult<u64> {
    let end = pos
        .checked_add(8)
        .ok_or_else(|| IoError::InvalidInput("u64 read overflow".to_string()))?;
    if end > bytes.len() {
        return Err(IoError::UnexpectedEof);
    }
    let val = u64::from_le_bytes(bytes[*pos..end].try_into().unwrap());
    *pos = end;
    Ok(val)
}

fn encode_bytes(buf: &mut Vec<u8>, bytes: &[u8]) -> IoResult<()> {
    let len = u32::try_from(bytes.len())
        .map_err(|_| IoError::InvalidInput("slice exceeds u32::MAX".to_string()))?;
    buf.extend_from_slice(&len.to_le_bytes());
    buf.extend_from_slice(bytes);
    Ok(())
}

fn read_u8(bytes: &[u8], pos: &mut usize) -> IoResult<u8> {
    if *pos >= bytes.len() {
        return Err(IoError::UnexpectedEof);
    }
    let b = bytes[*pos];
    *pos += 1;
    Ok(b)
}

fn read_u32(bytes: &[u8], pos: &mut usize) -> IoResult<u32> {
    if *pos + 4 > bytes.len() {
        return Err(IoError::UnexpectedEof);
    }
    let val = u32::from_le_bytes(bytes[*pos..*pos + 4].try_into().unwrap());
    *pos += 4;
    Ok(val)
}

fn read_bytes(bytes: &[u8], pos: &mut usize) -> IoResult<Vec<u8>> {
    let len = read_u32(bytes, pos)? as usize;
    let end = pos
        .checked_add(len)
        .ok_or_else(|| IoError::InvalidInput("bytes length overflow".to_string()))?;
    if end > bytes.len() {
        return Err(IoError::UnexpectedEof);
    }
    let out = bytes[*pos..end].to_vec();
    *pos = end;
    Ok(out)
}

/// Replicated KV node combining a durable `RaftNode` and a `RowStore` state machine.
pub struct ReplicatedKvNode<E: Environment> {
    raft: RaftNode<E>,
    store: RowStore<E>,
    last_applied: u64,
    compact_threshold: u64,
    compactions: u64,
}

impl<E: Environment> ReplicatedKvNode<E> {
    pub fn open(
        env: &mut E,
        prefix: &str,
        raft_cfg: RaftConfig,
        compact_threshold: u64,
    ) -> IoResult<Self> {
        let mut raft = RaftNode::open(env, &format!("{prefix}_raft"), raft_cfg)?;
        let mut store = RowStore::open(env, &format!("{prefix}_kv"))?;

        if raft.snapshot_index() > store.latest_lsn() && !raft.snapshot_data().is_empty() {
            let snap_idx = raft.snapshot_index();
            let snap_bytes = raft.snapshot_data().to_vec();
            store.install_snapshot_bytes(env, snap_idx, &snap_bytes)?;
        }
        let _ = raft.take_pending_snapshot();

        let last_applied = store.latest_lsn();
        Ok(Self {
            raft,
            store,
            last_applied,
            compact_threshold,
            compactions: 0,
        })
    }

    pub fn propose_kv(&mut self, env: &mut E, cmd: KvCommand) -> IoResult<Option<u64>> {
        let payload = cmd.encode()?;
        self.raft.propose(env, payload)
    }

    pub fn tick(&mut self, env: &mut E) -> IoResult<Vec<(NodeId, RaftMessage)>> {
        self.raft.tick(env)
    }

    pub fn step(
        &mut self,
        env: &mut E,
        from: NodeId,
        msg: RaftMessage,
    ) -> IoResult<Vec<(NodeId, RaftMessage)>> {
        self.raft.step(env, from, msg)
    }

    /// Applies any newly installed Raft snapshot and newly committed log entries into `RowStore`,
    /// triggering Raft log compaction once `compact_threshold` new entries have been applied.
    pub fn apply_committed(&mut self, env: &mut E) -> IoResult<usize> {
        let mut applied = 0usize;

        if let Some((snap_idx, snap_bytes)) = self.raft.take_pending_snapshot() {
            if snap_idx > self.last_applied {
                self.store.install_snapshot_bytes(env, snap_idx, &snap_bytes)?;
                self.last_applied = snap_idx;
                applied += 1;
            }
        }

        let pending = self.raft.committed_entries_since(self.last_applied).to_vec();
        if !pending.is_empty() {
            for entry in pending {
                debug_assert_eq!(entry.index, self.last_applied + 1);
                match KvCommand::decode(&entry.command)? {
                    KvCommand::Put { key, value } => self.store.put(&key, &value)?,
                    KvCommand::Delete { key } => self.store.delete(&key)?,
                    KvCommand::Batch(batch) => self.store.apply_batch(&batch)?,
                    KvCommand::TxnPrepare { txn_id, batch } => {
                        let mut staged = WriteBatch::new();
                        staged.put(txn_pending_key(txn_id), encode_write_batch(&batch)?);
                        // Exactly one RowStore WAL frame per Raft entry keeps
                        // store.latest_lsn aligned with last_applied.
                        self.store.apply_batch(&staged)?;
                    }
                    KvCommand::TxnCommit { txn_id } => {
                        let pending_key = txn_pending_key(txn_id);
                        let mut commit = WriteBatch::new();
                        if let Some(raw) = self.store.get(&pending_key)? {
                            let staged = decode_write_batch(&raw)?;
                            for op in staged.ops() {
                                match op {
                                    BatchOp::Put { key, value } => commit.put(key.clone(), value.clone()),
                                    BatchOp::Delete { key } => commit.delete(key.clone()),
                                    BatchOp::DeleteRange { start, end } => {
                                        commit.delete_range(start.clone(), end.clone())
                                    }
                                }
                            }
                        }
                        commit.delete(pending_key);
                        commit.put(txn_finished_key(txn_id), Vec::new());
                        self.store.apply_batch(&commit)?;
                    }
                    KvCommand::TxnAbort { txn_id } => {
                        let mut abort = WriteBatch::new();
                        abort.delete(txn_pending_key(txn_id));
                        abort.put(txn_finished_key(txn_id), Vec::new());
                        self.store.apply_batch(&abort)?;
                    }
                }
                self.last_applied = entry.index;
                applied += 1;
            }
            self.store.flush()?;
        }

        if self.compact_threshold > 0
            && self.last_applied >= self.raft.snapshot_index() + self.compact_threshold
            && self.last_applied <= self.raft.commit_index()
        {
            let snap_bytes = self.store.export_snapshot_at_lsn(self.last_applied)?;
            self.raft.compact_log(env, self.last_applied, snap_bytes)?;
            self.compactions += 1;
        }

        Ok(applied)
    }

    pub fn get(&self, key: &[u8]) -> IoResult<Option<Vec<u8>>> {
        if is_internal_key(key) {
            return Ok(None);
        }
        self.store.get(key)
    }

    pub fn scan(&self, start: &[u8], end: &[u8]) -> IoResult<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut rows = self.store.scan(start, end)?;
        rows.retain(|(key, _)| !is_internal_key(key));
        Ok(rows)
    }

    pub fn raft(&self) -> &RaftNode<E> {
        &self.raft
    }

    pub fn store(&self) -> &RowStore<E> {
        &self.store
    }

    /// Deterministic byte-for-byte image of the replicated state machine storage at
    /// the last applied Raft index.
    pub fn storage_image_bytes(&self) -> IoResult<Vec<u8>> {
        self.store.export_snapshot_at_lsn(self.last_applied)
    }

    pub fn last_applied(&self) -> u64 {
        self.last_applied
    }

    pub fn compactions(&self) -> u64 {
        self.compactions
    }

    pub fn pending_txn_count(&self) -> usize {
        let mut prefix = INTERNAL_TXN_PREFIX.to_vec();
        prefix.push(b'p');
        let (start, end) = prefix_bounds(&prefix);
        self.store.scan(&start, &end).map(|rows| rows.len()).unwrap_or(0)
    }

    pub fn finished_txn_count(&self) -> usize {
        let mut prefix = INTERNAL_TXN_PREFIX.to_vec();
        prefix.push(b'f');
        let (start, end) = prefix_bounds(&prefix);
        self.store.scan(&start, &end).map(|rows| rows.len()).unwrap_or(0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_kv_command_roundtrip() {
        let mut batch = WriteBatch::new();
        batch.put(b"a", b"1");
        batch.delete(b"b");

        let mut txn_batch = WriteBatch::new();
        txn_batch.put(b"x", b"1");
        txn_batch.delete(b"y");
        let cmds = vec![
            KvCommand::Put {
                key: b"k1".to_vec(),
                value: b"v1".to_vec(),
            },
            KvCommand::Delete {
                key: b"k2".to_vec(),
            },
            KvCommand::Batch(batch),
            KvCommand::TxnPrepare {
                txn_id: 7,
                batch: txn_batch,
            },
            KvCommand::TxnCommit { txn_id: 7 },
            KvCommand::TxnAbort { txn_id: 8 },
        ];

        for cmd in cmds {
            let encoded = cmd.encode().unwrap();
            let decoded = KvCommand::decode(&encoded).unwrap();
            assert_eq!(cmd, decoded);
        }
    }
}
