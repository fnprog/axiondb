//! Deterministic key-to-shard routing and batch partitioning.

use std::collections::BTreeMap;

use axion_hal::crc32c;
use axion_storage::{BatchOp, WriteBatch};

/// Deterministic router mapping keys to shard groups by CRC32C(key) modulo shard count.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShardRouter {
    num_shards: u32,
}

impl ShardRouter {
    pub fn new(num_shards: u32) -> Self {
        assert!(num_shards >= 1, "shard count must be >= 1");
        Self { num_shards }
    }

    pub fn shard_count(&self) -> usize {
        self.num_shards as usize
    }

    pub fn shard_for_key(&self, key: &[u8]) -> usize {
        (crc32c(key) % self.num_shards) as usize
    }

    /// Splits a `WriteBatch` into per-shard batches, preserving operation order within a shard.
    pub fn partition_batch(&self, batch: &WriteBatch) -> BTreeMap<usize, WriteBatch> {
        let mut per_shard: BTreeMap<usize, WriteBatch> = BTreeMap::new();
        for op in batch.ops() {
            match op {
                BatchOp::Put { key, value } => {
                    let shard = self.shard_for_key(key);
                    per_shard
                        .entry(shard)
                        .or_default()
                        .put(key.clone(), value.clone());
                }
                BatchOp::Delete { key } => {
                    let shard = self.shard_for_key(key);
                    per_shard.entry(shard).or_default().delete(key.clone());
                }
                BatchOp::DeleteRange { start, end } => {
                    if start < end {
                        for shard in 0..self.shard_count() {
                            per_shard
                                .entry(shard)
                                .or_default()
                                .delete_range(start.clone(), end.clone());
                        }
                    }
                }
            }
        }
        per_shard
    }
}
