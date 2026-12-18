//! Replicated KV state machine (`axion-db`) combining `axion-consensus` and `axion-storage`.

use axion_consensus::{NodeId, RaftConfig, RaftMessage, RaftNode};
use axion_hal::{Environment, IoError, IoResult};
use axion_storage::{BatchOp, RowStore, StorageEngine, WriteBatch};

const CMD_PUT: u8 = 1;
const CMD_DELETE: u8 = 2;
const CMD_BATCH: u8 = 3;

/// Replicated KV mutation command serialized into Raft log entries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KvCommand {
    Put { key: Vec<u8>, value: Vec<u8> },
    Delete { key: Vec<u8> },
    Batch(WriteBatch),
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
                let count = u32::try_from(batch.len())
                    .map_err(|_| IoError::InvalidInput("batch too large".to_string()))?;
                buf.extend_from_slice(&count.to_le_bytes());
                for op in batch.ops() {
                    match op {
                        BatchOp::Put { key, value } => {
                            buf.push(CMD_PUT);
                            encode_bytes(&mut buf, key)?;
                            encode_bytes(&mut buf, value)?;
                        }
                        BatchOp::Delete { key } => {
                            buf.push(CMD_DELETE);
                            encode_bytes(&mut buf, key)?;
                        }
                    }
                }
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
            CMD_BATCH => {
                let count = read_u32(bytes, &mut pos)? as usize;
                let mut batch = WriteBatch::new();
                for _ in 0..count {
                    let op_tag = read_u8(bytes, &mut pos)?;
                    match op_tag {
                        CMD_PUT => {
                            let k = read_bytes(bytes, &mut pos)?;
                            let v = read_bytes(bytes, &mut pos)?;
                            batch.put(k, v);
                        }
                        CMD_DELETE => {
                            let k = read_bytes(bytes, &mut pos)?;
                            batch.delete(k);
                        }
                        other => {
                            return Err(IoError::InvalidInput(format!(
                                "unknown batch op tag: {other}"
                            )))
                        }
                    }
                }
                KvCommand::Batch(batch)
            }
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
        self.store.get(key)
    }

    pub fn scan(&self, start: &[u8], end: &[u8]) -> IoResult<Vec<(Vec<u8>, Vec<u8>)>> {
        self.store.scan(start, end)
    }

    pub fn raft(&self) -> &RaftNode<E> {
        &self.raft
    }

    pub fn store(&self) -> &RowStore<E> {
        &self.store
    }

    pub fn last_applied(&self) -> u64 {
        self.last_applied
    }

    pub fn compactions(&self) -> u64 {
        self.compactions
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

        let cmds = vec![
            KvCommand::Put {
                key: b"k1".to_vec(),
                value: b"v1".to_vec(),
            },
            KvCommand::Delete {
                key: b"k2".to_vec(),
            },
            KvCommand::Batch(batch),
        ];

        for cmd in cmds {
            let encoded = cmd.encode().unwrap();
            let decoded = KvCommand::decode(&encoded).unwrap();
            assert_eq!(cmd, decoded);
        }
    }
}
