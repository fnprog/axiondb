//! Versioned token-range routing tables used for deterministic shard resharding.
//!
//! Keys are mapped to a 32-bit CRC32C token. A `RoutingTable` partitions the
//! full token space `[0, 2^32)` into contiguous ranges owned by shard groups and
//! carries a monotonically increasing `version` that is bumped on each cutover.

use axion_hal::crc32c;
use axion_storage::{BatchOp, WriteBatch};

pub const TOKEN_SPACE: u64 = 1u64 << 32;
const ROUTING_MAGIC: u32 = 0x4158_5254; // "AXRT"
const ROUTING_VERSION: u32 = 1;

/// One contiguous half-open token range `[start, end_exclusive)` owned by `shard`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TokenRange {
    pub start: u32,
    pub end_exclusive: u64,
    pub shard: usize,
}

/// Deterministic resharding operations applied to a routing table at cutover.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReshardOp {
    /// Split the range containing `at_token` and give the right part to `new_owner`.
    Split { at_token: u32, new_owner: usize },
    /// Move `[start_token, end_exclusive)` to `new_owner`, splitting ranges as needed.
    Move {
        start_token: u32,
        end_exclusive: u64,
        new_owner: usize,
    },
    /// Merge the two ranges adjacent at `boundary_token` under `new_owner`.
    Merge { boundary_token: u32, new_owner: usize },
}

/// Versioned token-range routing table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoutingTable {
    version: u64,
    shard_count: usize,
    ranges: Vec<TokenRange>,
}

impl RoutingTable {
    /// Builds a uniform version-1 table covering the token space with `shard_count` shards.
    pub fn uniform(shard_count: usize) -> Self {
        assert!(shard_count >= 1, "shard count must be >= 1");
        let mut ranges = Vec::with_capacity(shard_count);
        for shard in 0..shard_count {
            let start = ((shard as u64) * TOKEN_SPACE / shard_count as u64) as u32;
            let end_exclusive = ((shard as u64 + 1) * TOKEN_SPACE / shard_count as u64) as u64;
            ranges.push(TokenRange {
                start,
                end_exclusive,
                shard,
            });
        }
        Self {
            version: 1,
            shard_count,
            ranges,
        }
    }

    pub fn version(&self) -> u64 {
        self.version
    }

    pub fn shard_count(&self) -> usize {
        self.shard_count
    }

    pub fn ranges(&self) -> &[TokenRange] {
        &self.ranges
    }

    pub fn shard_for_token(&self, token: u32) -> usize {
        let token_u64 = token as u64;
        let idx = self
            .ranges
            .partition_point(|range| range.end_exclusive <= token_u64);
        self.ranges[idx].shard
    }

    pub fn shard_for_key(&self, key: &[u8]) -> usize {
        self.shard_for_token(crc32c(key))
    }

    /// Returns the unique old owners overlapping `[start, end_exclusive)` in sorted order.
    pub fn owners_in_span(&self, start: u32, end_exclusive: u64) -> Vec<usize> {
        let mut owners = Vec::new();
        for range in &self.ranges {
            if ((range.start as u64)) >= end_exclusive {
                break;
            }
            if range.end_exclusive <= start as u64 {
                continue;
            }
            if !owners.contains(&range.shard) {
                owners.push(range.shard);
            }
        }
        owners.sort_unstable();
        owners
    }

    /// Applies a reshard operation, returning the next table with `version + 1`.
    pub fn apply(&self, op: &ReshardOp) -> Result<RoutingTable, String> {
        let mut ranges = self.ranges.clone();
        match op {
            ReshardOp::Split {
                at_token,
                new_owner,
            } => {
                if *new_owner >= self.shard_count {
                    return Err(format!("new owner shard {new_owner} out of range"));
                }
                let token = *at_token as u64;
                let idx = ranges
                    .iter()
                    .position(|r| (r.start as u64) < token && token < r.end_exclusive)
                    .ok_or_else(|| {
                        format!("split token {at_token} is not inside any shard range")
                    })?;
                let old = ranges[idx].clone();
                if old.shard == *new_owner {
                    return Err(format!(
                        "split owner {new_owner} already owns token range containing {at_token}"
                    ));
                }
                ranges[idx].end_exclusive = token;
                ranges.insert(
                    idx + 1,
                    TokenRange {
                        start: *at_token,
                        end_exclusive: old.end_exclusive,
                        shard: *new_owner,
                    },
                );
            }
            ReshardOp::Move {
                start_token,
                end_exclusive,
                new_owner,
            } => {
                if *new_owner >= self.shard_count {
                    return Err(format!("new owner shard {new_owner} out of range"));
                }
                validate_span(*start_token, *end_exclusive)?;
                ranges = split_ranges_at(&ranges, *start_token as u64);
                ranges = split_ranges_at(&ranges, *end_exclusive);
                let mut changed = false;
                for range in &mut ranges {
                    if ((range.start as u64)) >= *start_token as u64
                        && range.end_exclusive <= *end_exclusive
                    {
                        if range.shard != *new_owner {
                            changed = true;
                        }
                        range.shard = *new_owner;
                    }
                }
                if !changed {
                    return Err("move does not change any shard ownership".to_string());
                }
            }
            ReshardOp::Merge {
                boundary_token,
                new_owner,
            } => {
                if *new_owner >= self.shard_count {
                    return Err(format!("new owner shard {new_owner} out of range"));
                }
                let boundary = *boundary_token as u64;
                if boundary == 0 || boundary >= TOKEN_SPACE {
                    return Err("merge boundary must be inside the token space".to_string());
                }
                let idx = ranges
                    .iter()
                    .position(|r| r.end_exclusive == boundary)
                    .ok_or_else(|| {
                        format!("no range boundary at token {boundary_token}")
                    })?;
                if idx + 1 >= ranges.len() || (ranges[idx + 1].start as u64) != boundary {
                    return Err("merge boundary does not separate two ranges".to_string());
                }
                let left = ranges[idx].clone();
                let right = ranges[idx + 1].clone();
                if left.shard == *new_owner && right.shard == *new_owner {
                    return Err("merge does not change any shard ownership".to_string());
                }
                ranges[idx].end_exclusive = right.end_exclusive;
                ranges[idx].shard = *new_owner;
                ranges.remove(idx + 1);
            }
        }
        ranges = normalize_ranges(ranges);
        validate_ranges(&ranges, self.shard_count)?;
        Ok(RoutingTable {
            version: self.version + 1,
            shard_count: self.shard_count,
            ranges,
        })
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(32 + self.ranges.len() * 16);
        out.extend_from_slice(&ROUTING_MAGIC.to_le_bytes());
        out.extend_from_slice(&ROUTING_VERSION.to_le_bytes());
        out.extend_from_slice(&self.version.to_le_bytes());
        out.extend_from_slice(&(self.shard_count as u32).to_le_bytes());
        out.extend_from_slice(&(self.ranges.len() as u32).to_le_bytes());
        for range in &self.ranges {
            out.extend_from_slice(&range.start.to_le_bytes());
            out.extend_from_slice(&range.end_exclusive.to_le_bytes());
            out.extend_from_slice(&(range.shard as u32).to_le_bytes());
        }
        let crc = crc32c(&out);
        out.extend_from_slice(&crc.to_le_bytes());
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        if bytes.len() < 24 + 4 {
            return Err("routing table too small".to_string());
        }
        let body_len = bytes.len() - 4;
        let stored = u32::from_le_bytes(bytes[body_len..].try_into().unwrap());
        if crc32c(&bytes[..body_len]) != stored {
            return Err("routing table CRC32C mismatch".to_string());
        }
        let mut pos = 0usize;
        let magic = read_u32(bytes, &mut pos)?;
        if magic != ROUTING_MAGIC {
            return Err("invalid routing table magic".to_string());
        }
        let format = read_u32(bytes, &mut pos)?;
        if format != ROUTING_VERSION {
            return Err(format!("unsupported routing table version {format}"));
        }
        let version = read_u64(bytes, &mut pos)?;
        let shard_count = read_u32(bytes, &mut pos)? as usize;
        let range_count = read_u32(bytes, &mut pos)? as usize;
        if shard_count == 0 || range_count == 0 || range_count > 1_000_000 {
            return Err("invalid routing table dimensions".to_string());
        }
        let mut ranges = Vec::with_capacity(range_count.min(1024));
        for _ in 0..range_count {
            let start = read_u32(bytes, &mut pos)?;
            let end_exclusive = read_u64(bytes, &mut pos)?;
            let shard = read_u32(bytes, &mut pos)? as usize;
            ranges.push(TokenRange {
                start,
                end_exclusive,
                shard,
            });
        }
        if pos != body_len {
            return Err("trailing bytes in routing table".to_string());
        }
        validate_ranges(&ranges, shard_count)?;
        Ok(Self {
            version,
            shard_count,
            ranges,
        })
    }

    /// Partitions a write batch according to this routing table.
    pub fn partition_batch(&self, batch: &WriteBatch) -> std::collections::BTreeMap<usize, WriteBatch> {
        let mut per_shard: std::collections::BTreeMap<usize, WriteBatch> =
            std::collections::BTreeMap::new();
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
                    per_shard
                        .entry(shard)
                        .or_default()
                        .delete(key.clone());
                }
                BatchOp::DeleteRange { start, end } => {
                    if start < end {
                        for shard in 0..self.shard_count {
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

fn validate_span(start: u32, end_exclusive: u64) -> Result<(), String> {
    if end_exclusive <= start as u64 || end_exclusive > TOKEN_SPACE {
        return Err(format!(
            "invalid token span [{start}, {end_exclusive}) for token space [0, {TOKEN_SPACE})"
        ));
    }
    Ok(())
}

fn split_ranges_at(ranges: &[TokenRange], token: u64) -> Vec<TokenRange> {
    let mut out = Vec::with_capacity(ranges.len() + 1);
    for range in ranges {
        if ((range.start as u64)) < token && token < range.end_exclusive {
            out.push(TokenRange {
                start: range.start,
                end_exclusive: token,
                shard: range.shard,
            });
            out.push(TokenRange {
                start: token as u32,
                end_exclusive: range.end_exclusive,
                shard: range.shard,
            });
        } else {
            out.push(range.clone());
        }
    }
    out
}

fn normalize_ranges(ranges: Vec<TokenRange>) -> Vec<TokenRange> {
    let mut out: Vec<TokenRange> = Vec::with_capacity(ranges.len());
    for range in ranges {
        if let Some(last) = out.last_mut() {
            if last.shard == range.shard && last.end_exclusive == (range.start as u64) {
                last.end_exclusive = range.end_exclusive;
                continue;
            }
        }
        out.push(range);
    }
    out
}

fn validate_ranges(ranges: &[TokenRange], shard_count: usize) -> Result<(), String> {
    if ranges.is_empty() {
        return Err("routing table has no ranges".to_string());
    }
    let mut cursor = 0u64;
    for range in ranges {
        if range.shard >= shard_count {
            return Err(format!("routing range owner {} out of range", range.shard));
        }
        if ((range.start as u64)) != cursor || range.end_exclusive <= (range.start as u64) {
            return Err("routing ranges are not contiguous and non-empty".to_string());
        }
        cursor = range.end_exclusive;
    }
    if cursor != TOKEN_SPACE {
        return Err("routing ranges do not cover the full token space".to_string());
    }
    Ok(())
}

fn read_u32(bytes: &[u8], pos: &mut usize) -> Result<u32, String> {
    let end = pos.checked_add(4).ok_or_else(|| "routing read overflow".to_string())?;
    if end > bytes.len() {
        return Err("truncated routing table".to_string());
    }
    let value = u32::from_le_bytes(bytes[*pos..end].try_into().unwrap());
    *pos = end;
    Ok(value)
}

fn read_u64(bytes: &[u8], pos: &mut usize) -> Result<u64, String> {
    let end = pos.checked_add(8).ok_or_else(|| "routing read overflow".to_string())?;
    if end > bytes.len() {
        return Err("truncated routing table".to_string());
    }
    let value = u64::from_le_bytes(bytes[*pos..end].try_into().unwrap());
    *pos = end;
    Ok(value)
}
