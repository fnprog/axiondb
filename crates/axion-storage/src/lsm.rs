//! Disk-spilling LSM storage engine: WAL-backed memtable flushed into checksummed,
//! Bloom-filtered sorted SSTables, with full compaction on checkpoint.

use std::borrow::Borrow;
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use std::sync::Arc;

use axion_hal::{crc32c, Crc32c, Environment, IoError, IoResult, StorageFile};
use crate::WalFrame;
use axion_wal::{inspect_wal, Wal};

use crate::{
    batch_payload_len, encode_batch_into, encode_delete_into, encode_put_into, parse_single_op,
    BatchOp, CheckpointStats, RepairOptions, RepairReport, StorageEngine, StorageVerifyReport,
    VerifyIssue, WriteBatch, OP_BATCH, OP_DELETE, OP_DELETE_RANGE, OP_PUT,
};

pub(crate) const LSM_MANIFEST_MAGIC: u32 = 0x4158_4C4D; // "AXLM"
const MANIFEST_MAGIC: u32 = LSM_MANIFEST_MAGIC;
const MANIFEST_VERSION_V2: u32 = 2;
const MANIFEST_VERSION: u32 = 3;
const MANIFEST_FIXED_SIZE: usize = 8 + 8 + 8 + 8 + 4; // magic/version/gen/ckpt/next_id/count
const MANIFEST_CRC_SIZE: usize = 4;

const SST_MAGIC: u32 = 0x4158_4C53; // "AXLS"
const SST_FOOTER_MAGIC: u32 = 0x4158_4C46; // "AXLF"
const SST_VERSION: u32 = 1;
const SST_HEADER_SIZE: usize = 8;
const SST_FOOTER_SIZE: usize = 56;
const SST_ENTRY_PUT: u8 = 0x01;
const SST_ENTRY_TOMBSTONE: u8 = 0x02;
const BLOCK_TARGET_BYTES: usize = 4096;
const DEFAULT_COMPACTION_THRESHOLD: usize = 4;
const DEFAULT_AUTO_FLUSH_BYTES: usize = 4 * 1024 * 1024;
const DEFAULT_SST_BLOCK_CACHE_BLOCKS: usize = 1024;
const DEFAULT_SST_BLOCK_CACHE_BYTES: usize = 4 * 1024 * 1024;

/// Deterministic compaction policy for `LsmStore`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompactionStrategy {
    /// Legacy full merge: once active SST count exceeds `max_tables`, merge all
    /// active tables into one live-only table.
    SizeTiered { max_tables: usize },
    /// Keep up to `l0_max_tables` newest tables uncompacted as L0 and merge the
    /// older base window once it exceeds `base_max_tables`, splitting output by
    /// `target_sst_bytes` (0 = single output) into disjoint key-range tables.
    Leveled {
        l0_max_tables: usize,
        base_max_tables: usize,
        target_sst_bytes: usize,
    },
    /// Merge only the oldest `merge_tables` tables at a time when the active table
    /// count exceeds `max_tables`, leaving newer tables untouched.
    Incremental {
        max_tables: usize,
        merge_tables: usize,
    },
}

/// WAL commit durability policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncPolicy {
    /// Legacy default: mutations only append to the WAL; `flush()` / `checkpoint()`
    /// call `sync_all()`. A crash may lose un-synced writes (torn tail truncated).
    OnFlush,
    /// Sync after every mutation frame (`put`, `delete`, `apply_batch`).
    Always,
    /// Sync once every `frames` mutation frames (1 == Always); `flush()` always syncs.
    EveryN { frames: u64 },
}

/// Deterministic configuration for `LsmStore`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LsmConfig {
    pub compaction: CompactionStrategy,
    /// Keep the previous manifest + its SSTs/WAL as `{prefix}.manifest.bak` for
    /// repair fallback. Default false preserves legacy single-manifest cleanup.
    pub manifest_backup: bool,
    pub sync_policy: SyncPolicy,
    /// Verify every SST block checksum when opening (default loads metadata only,
    /// checking block CRCs lazily on read).
    pub verify_blocks_on_open: bool,
    /// Maximum number of decoded SST blocks retained in the per-store block cache
    /// (0 disables the cache). Cached blocks are immutable: each block is CRC-checked
    /// and structurally validated once on first read, then reused until eviction,
    /// checkpoint/compaction clear, or store reopen. External mutation of an SST file
    /// behind an open store may be masked by already-cached blocks.
    pub cache_blocks: usize,
    /// Maximum total raw bytes of decoded SST blocks retained in the block cache
    /// (0 disables the cache).
    pub cache_bytes: usize,
}

impl Default for LsmConfig {
    fn default() -> Self {
        Self {
            compaction: CompactionStrategy::SizeTiered {
                max_tables: DEFAULT_COMPACTION_THRESHOLD,
            },
            manifest_backup: false,
            sync_policy: SyncPolicy::OnFlush,
            verify_blocks_on_open: false,
            cache_blocks: DEFAULT_SST_BLOCK_CACHE_BLOCKS,
            cache_bytes: DEFAULT_SST_BLOCK_CACHE_BYTES,
        }
    }
}

impl LsmConfig {
    fn validate(&self) -> IoResult<()> {
        match self.compaction {
            CompactionStrategy::SizeTiered { max_tables } => {
                if max_tables == 0 {
                    return Err(IoError::InvalidInput(
                        "compaction max_tables must be >= 1".to_string(),
                    ));
                }
            }
            CompactionStrategy::Leveled {
                l0_max_tables,
                base_max_tables,
                ..
            } => {
                if l0_max_tables == 0 || base_max_tables == 0 {
                    return Err(IoError::InvalidInput(
                        "leveled l0_max_tables and base_max_tables must be >= 1".to_string(),
                    ));
                }
            }
            CompactionStrategy::Incremental {
                max_tables,
                merge_tables,
            } => {
                if max_tables == 0 || merge_tables == 0 {
                    return Err(IoError::InvalidInput(
                        "incremental max_tables and merge_tables must be >= 1".to_string(),
                    ));
                }
            }
        }
        if let SyncPolicy::EveryN { frames } = self.sync_policy {
            if frames == 0 {
                return Err(IoError::InvalidInput(
                    "sync policy EveryN frames must be >= 1".to_string(),
                ));
            }
        }
        Ok(())
    }
}

fn manifest_path(prefix: &str) -> String {
    format!("{prefix}.manifest")
}

fn manifest_tmp_path(prefix: &str) -> String {
    format!("{prefix}.manifest.tmp")
}

fn manifest_backup_path(prefix: &str) -> String {
    format!("{prefix}.manifest.bak")
}

fn manifest_backup_tmp_path(prefix: &str) -> String {
    format!("{prefix}.manifest.bak.tmp")
}

fn wal_segment_path(prefix: &str, generation: u64) -> String {
    format!("{prefix}.wal.{generation:016x}")
}

fn sst_path(prefix: &str, id: u64) -> String {
    format!("{prefix}.sst.{id:016x}")
}

fn sst_tmp_path(prefix: &str, id: u64) -> String {
    format!("{prefix}.sst.{id:016x}.tmp")
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Manifest {
    wal_generation: u64,
    checkpoint_lsn: u64,
    active_ssts: Vec<u64>, // oldest -> newest
    next_sst_id: u64,
}

fn encode_manifest(m: &Manifest) -> Vec<u8> {
    let count = u32::try_from(m.active_ssts.len()).expect("active SST count fits u32");
    let mut buf = Vec::with_capacity(MANIFEST_FIXED_SIZE + m.active_ssts.len() * 8 + MANIFEST_CRC_SIZE);
    buf.extend_from_slice(&MANIFEST_MAGIC.to_le_bytes());
    buf.extend_from_slice(&MANIFEST_VERSION.to_le_bytes());
    buf.extend_from_slice(&m.wal_generation.to_le_bytes());
    buf.extend_from_slice(&m.checkpoint_lsn.to_le_bytes());
    buf.extend_from_slice(&m.next_sst_id.to_le_bytes());
    buf.extend_from_slice(&count.to_le_bytes());
    for id in &m.active_ssts {
        buf.extend_from_slice(&id.to_le_bytes());
    }
    let crc = crc32c(&buf);
    buf.extend_from_slice(&crc.to_le_bytes());
    buf
}

fn decode_manifest(buf: &[u8]) -> IoResult<Manifest> {
    if buf.len() < MANIFEST_FIXED_SIZE + MANIFEST_CRC_SIZE {
        return Err(IoError::InvalidInput(format!(
            "invalid LSM manifest size {} (< minimum)",
            buf.len()
        )));
    }
    let body_len = buf.len() - MANIFEST_CRC_SIZE;
    let stored_crc = u32::from_le_bytes(buf[body_len..].try_into().unwrap());
    if crc32c(&buf[..body_len]) != stored_crc {
        return Err(IoError::InvalidInput(
            "LSM manifest CRC32C mismatch".to_string(),
        ));
    }
    let magic = u32::from_le_bytes(buf[0..4].try_into().unwrap());
    let version = u32::from_le_bytes(buf[4..8].try_into().unwrap());
    let wal_generation = u64::from_le_bytes(buf[8..16].try_into().unwrap());
    let checkpoint_lsn = u64::from_le_bytes(buf[16..24].try_into().unwrap());
    let next_sst_id = u64::from_le_bytes(buf[24..32].try_into().unwrap());
    let count = u32::from_le_bytes(buf[32..36].try_into().unwrap()) as usize;
    if magic != MANIFEST_MAGIC {
        return Err(IoError::InvalidInput(
            "invalid LSM manifest magic".to_string(),
        ));
    }
    if version != MANIFEST_VERSION && version != MANIFEST_VERSION_V2 {
        return Err(IoError::InvalidInput(format!(
            "unsupported LSM manifest version {version}, expected {MANIFEST_VERSION} or {MANIFEST_VERSION_V2}"
        )));
    }
    if wal_generation == 0 || next_sst_id == 0 {
        return Err(IoError::InvalidInput(
            "LSM manifest generation and next_sst_id must be >= 1".to_string(),
        ));
    }
    let expected_len = MANIFEST_FIXED_SIZE
        .checked_add(count.checked_mul(8).ok_or_else(|| {
            IoError::InvalidInput("LSM manifest SST count overflow".to_string())
        })?)
        .ok_or_else(|| IoError::InvalidInput("LSM manifest length overflow".to_string()))?;
    if body_len != expected_len {
        return Err(IoError::InvalidInput(
            "LSM manifest body length mismatch".to_string(),
        ));
    }
    let mut active_ssts = Vec::with_capacity(count.min(1024));
    let mut seen = std::collections::BTreeSet::new();
    let mut pos = MANIFEST_FIXED_SIZE;
    for _ in 0..count {
        let id = u64::from_le_bytes(buf[pos..pos + 8].try_into().unwrap());
        pos += 8;
        if id == 0 || id >= next_sst_id {
            return Err(IoError::InvalidInput(
                "LSM manifest SST id must be in 1..next_sst_id".to_string(),
            ));
        }
        if !seen.insert(id) {
            return Err(IoError::InvalidInput(
                "LSM manifest contains duplicate SST ids".to_string(),
            ));
        }
        if version == MANIFEST_VERSION_V2 {
            if let Some(prev) = active_ssts.last() {
                if *prev >= id {
                    return Err(IoError::InvalidInput(
                        "LSM manifest active SST ids must be strictly increasing".to_string(),
                    ));
                }
            }
        }
        active_ssts.push(id);
    }
    Ok(Manifest {
        wal_generation,
        checkpoint_lsn,
        active_ssts,
        next_sst_id,
    })
}

fn read_manifest_bytes<E: Environment>(env: &mut E, path: &str) -> IoResult<Vec<u8>> {
    let file = env.open_file(path)?;
    let len = file.len()?;
    if len > 16 * 1024 * 1024 {
        return Err(IoError::InvalidInput(
            "LSM manifest too large".to_string(),
        ));
    }
    let len_usize = usize::try_from(len)
        .map_err(|_| IoError::InvalidInput("LSM manifest too large".to_string()))?;
    let mut buf = vec![0u8; len_usize];
    if len_usize > 0 {
        file.read_exact_at(0, &mut buf)?;
    }
    Ok(buf)
}

fn read_manifest<E: Environment>(env: &mut E, path: &str) -> IoResult<Manifest> {
    decode_manifest(&read_manifest_bytes(env, path)?)
}

fn write_and_sync_file<E: Environment>(env: &mut E, path: &str, bytes: &[u8]) -> IoResult<()> {
    let mut file = env.open_file(path)?;
    file.set_len(0)?;
    file.write_all_at(0, bytes)?;
    file.sync_all()?;
    Ok(())
}

fn write_bytes_atomic<E: Environment>(
    env: &mut E,
    tmp_path: &str,
    final_path: &str,
    bytes: &[u8],
) -> IoResult<()> {
    write_and_sync_file(env, tmp_path, bytes)?;
    env.rename_file(tmp_path, final_path)?;
    Ok(())
}

fn write_manifest_atomic<E: Environment>(
    env: &mut E,
    prefix: &str,
    manifest: &Manifest,
    manifest_backup: bool,
) -> IoResult<()> {
    let tmp = manifest_tmp_path(prefix);
    let final_path = manifest_path(prefix);
    let encoded = encode_manifest(manifest);
    if manifest_backup && env.file_exists(&final_path) {
        let previous = read_manifest_bytes(env, &final_path)?;
        write_bytes_atomic(
            env,
            &manifest_backup_tmp_path(prefix),
            &manifest_backup_path(prefix),
            &previous,
        )?;
    }
    write_bytes_atomic(env, &tmp, &final_path, &encoded)
}

fn hash64(bytes: &[u8], seed: u64) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64 ^ seed;
    for &byte in bytes {
        hash ^= byte as u64;
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash
}

fn bloom_new(upper_entries: u64) -> IoResult<Vec<u8>> {
    if upper_entries == 0 {
        return Ok(Vec::new());
    }
    let bits = upper_entries.saturating_mul(10).max(64);
    let len = usize::try_from((bits + 7) / 8)
        .map_err(|_| IoError::InvalidInput("bloom filter too large".to_string()))?;
    Ok(vec![0u8; len])
}

fn bloom_add(bloom: &mut [u8], key: &[u8]) {
    if bloom.is_empty() {
        return;
    }
    let bits = (bloom.len() as u64) * 8;
    let h1 = hash64(key, 0);
    let h2 = hash64(key, 0x9e37_79b9_7f4a_7c15) | 1;
    for i in 0..7u64 {
        let bit = (h1.wrapping_add(i.wrapping_mul(h2)) % bits) as usize;
        bloom[bit / 8] |= 1u8 << (bit % 8);
    }
}

fn bloom_may_contain(bloom: &[u8], key: &[u8]) -> bool {
    if bloom.is_empty() {
        return false;
    }
    let bits = (bloom.len() as u64) * 8;
    let h1 = hash64(key, 0);
    let h2 = hash64(key, 0x9e37_79b9_7f4a_7c15) | 1;
    for i in 0..7u64 {
        let bit = (h1.wrapping_add(i.wrapping_mul(h2)) % bits) as usize;
        if bloom[bit / 8] & (1u8 << (bit % 8)) == 0 {
            return false;
        }
    }
    true
}

const MEMTABLE_BLOOM_BYTES: usize = 64 * 1024;
const MEMTABLE_BLOOM_MASK: u64 = (MEMTABLE_BLOOM_BYTES as u64) * 8 - 1;

#[inline]
fn memtable_bloom_bits(key: &[u8]) -> [usize; 2] {
    let mut h = 0x9e37_79b9_7f4a_7c15u64 ^ (key.len() as u64);
    let mut chunks = key.chunks_exact(8);
    for chunk in &mut chunks {
        let word = u64::from_le_bytes(chunk.try_into().unwrap());
        h = (h ^ word).rotate_left(27).wrapping_mul(0x3c79_ac49_2ba7_b653);
    }
    let rem = chunks.remainder();
    if !rem.is_empty() {
        let mut tail = [0u8; 8];
        tail[..rem.len()].copy_from_slice(rem);
        h = (h ^ u64::from_le_bytes(tail))
            .rotate_left(27)
            .wrapping_mul(0x3c79_ac49_2ba7_b653);
    }
    let mask = MEMTABLE_BLOOM_MASK;
    let h2 = h.wrapping_mul(0x9e37_79b9_7f4a_7c15).rotate_left(31);
    [(h & mask) as usize, (h2 & mask) as usize]
}

#[inline]
fn memtable_bloom_add(bloom: &mut [u8], key: &[u8]) {
    for bit in memtable_bloom_bits(key) {
        bloom[bit >> 3] |= 1u8 << (bit & 7);
    }
}

#[inline]
fn memtable_bloom_may_contain(bloom: &[u8], key: &[u8]) -> bool {
    for bit in memtable_bloom_bits(key) {
        if bloom[bit >> 3] & (1u8 << (bit & 7)) == 0 {
            return false;
        }
    }
    true
}

#[derive(Debug, Clone)]
struct BlockMeta {
    first_key: Vec<u8>,
    last_key: Vec<u8>,
    offset: u64,
    len: u32,
    crc: u32,
}

#[derive(Debug, Clone, Copy)]
struct BlockEntry {
    key_start: u32,
    key_len: u32,
    val_len: u32,
    tombstone: bool,
}

/// Immutable, CRC-validated and structurally validated SST block retained by the
/// block cache together with its entry offset directory.
struct CachedBlock {
    data: Vec<u8>,
    entries: Vec<BlockEntry>,
}

impl CachedBlock {
    fn new(table_id: u64, data: Vec<u8>) -> IoResult<Self> {
        let entries = parse_block_spans(table_id, &data)?;
        Ok(Self { data, entries })
    }

    fn key(&self, entry: &BlockEntry) -> &[u8] {
        let start = entry.key_start as usize;
        let end = start + entry.key_len as usize;
        &self.data[start..end]
    }

    fn value(&self, entry: &BlockEntry) -> Option<&[u8]> {
        if entry.tombstone {
            return None;
        }
        let start = entry.key_start as usize + entry.key_len as usize;
        let end = start + entry.val_len as usize;
        Some(&self.data[start..end])
    }
}

fn parse_block_spans(table_id: u64, buf: &[u8]) -> IoResult<Vec<BlockEntry>> {
    let mut entries = Vec::new();
    let mut pos = 0usize;
    let mut prev_key: Option<&[u8]> = None;
    while pos < buf.len() {
        if pos + 9 > buf.len() {
            return Err(IoError::InvalidInput(format!(
                "truncated SST entry header in table {table_id}"
            )));
        }
        let kind = buf[pos];
        let key_len = u32::from_le_bytes(buf[pos + 1..pos + 5].try_into().unwrap());
        let val_len = u32::from_le_bytes(buf[pos + 5..pos + 9].try_into().unwrap());
        let key_start = pos + 9;
        let key_end = key_start
            .checked_add(key_len as usize)
            .ok_or_else(|| IoError::InvalidInput("SST key length overflow".to_string()))?;
        let val_end = key_end
            .checked_add(val_len as usize)
            .ok_or_else(|| IoError::InvalidInput("SST value length overflow".to_string()))?;
        if val_end > buf.len() {
            return Err(IoError::InvalidInput(format!(
                "truncated SST entry body in table {table_id}"
            )));
        }
        let key = &buf[key_start..key_end];
        let tombstone = match kind {
            SST_ENTRY_PUT => false,
            SST_ENTRY_TOMBSTONE => {
                if val_len != 0 {
                    return Err(IoError::InvalidInput(format!(
                        "tombstone entry has non-empty value in table {table_id}"
                    )));
                }
                true
            }
            other => {
                return Err(IoError::InvalidInput(format!(
                    "unknown SST entry kind {other} in table {table_id}"
                )))
            }
        };
        if let Some(prev) = prev_key {
            if key <= prev {
                return Err(IoError::InvalidInput(format!(
                    "unsorted SST entries in table {table_id}"
                )));
            }
        }
        prev_key = Some(key);
        entries.push(BlockEntry {
            key_start: u32::try_from(key_start)
                .map_err(|_| IoError::InvalidInput("SST block too large".to_string()))?,
            key_len,
            val_len,
            tombstone,
        });
        pos = val_end;
    }
    Ok(entries)
}

struct CacheEntry {
    block: Arc<CachedBlock>,
    last_used: u64,
}

#[derive(Default)]
struct SstBlockCacheInner {
    bytes: usize,
    tick: u64,
    entries: BTreeMap<(u64, usize), CacheEntry>,
    lru: BTreeSet<(u64, (u64, usize))>,
}

struct SstBlockCache {
    max_blocks: usize,
    max_bytes: usize,
    inner: RefCell<SstBlockCacheInner>,
}

impl SstBlockCache {
    fn new(max_blocks: usize, max_bytes: usize) -> Self {
        Self {
            max_blocks,
            max_bytes,
            inner: RefCell::new(SstBlockCacheInner::default()),
        }
    }

    fn disabled() -> Self {
        Self::new(0, 0)
    }

    fn enabled(&self) -> bool {
        self.max_blocks > 0 && self.max_bytes > 0
    }

    fn clear(&self) {
        let mut inner = self.inner.borrow_mut();
        inner.entries.clear();
        inner.lru.clear();
        inner.bytes = 0;
        inner.tick = 0;
    }

    #[cfg(test)]
    fn stats(&self) -> (usize, usize) {
        let inner = self.inner.borrow();
        (inner.entries.len(), inner.bytes)
    }

    fn get_block<E: Environment>(
        &self,
        table: &SstTable<E>,
        idx: usize,
    ) -> IoResult<Arc<CachedBlock>> {
        let key = (table.id, idx);
        if !self.enabled() {
            let data = table.read_block_buf(idx)?;
            return Ok(Arc::new(CachedBlock::new(table.id, data)?));
        }
        {
            let mut inner = self.inner.borrow_mut();
            if let Some(old_tick) = inner.entries.get(&key).map(|entry| entry.last_used) {
                inner.tick = inner.tick.wrapping_add(1);
                let tick = inner.tick;
                inner.lru.remove(&(old_tick, key));
                inner.lru.insert((tick, key));
                let entry = inner.entries.get_mut(&key).expect("cache entry present");
                entry.last_used = tick;
                return Ok(entry.block.clone());
            }
        }
        let data = table.read_block_buf(idx)?;
        let block = Arc::new(CachedBlock::new(table.id, data)?);
        let block_len = block.data.len();
        if block_len > self.max_bytes {
            return Ok(block);
        }
        let mut inner = self.inner.borrow_mut();
        if let Some(old) = inner.entries.remove(&key) {
            inner.bytes -= old.block.data.len();
            inner.lru.remove(&(old.last_used, key));
        }
        inner.tick = inner.tick.wrapping_add(1);
        let tick = inner.tick;
        inner.bytes += block_len;
        inner.entries.insert(
            key,
            CacheEntry {
                block: block.clone(),
                last_used: tick,
            },
        );
        inner.lru.insert((tick, key));
        while inner.bytes > self.max_bytes || inner.entries.len() > self.max_blocks {
            let Some(&(evict_tick, evict_key)) = inner.lru.iter().next() else {
                break;
            };
            inner.lru.remove(&(evict_tick, evict_key));
            if let Some(evicted) = inner.entries.remove(&evict_key) {
                inner.bytes -= evicted.block.data.len();
            }
        }
        Ok(block)
    }
}

struct SstTable<E: Environment> {
    id: u64,
    path: String,
    file: E::File,
    blocks: Vec<BlockMeta>,
    bloom: Vec<u8>,
    entry_count: u64,
}

fn write_len_prefixed(buf: &mut Vec<u8>, bytes: &[u8]) -> IoResult<()> {
    let len = u32::try_from(bytes.len())
        .map_err(|_| IoError::InvalidInput("SST key exceeds u32::MAX".to_string()))?;
    buf.extend_from_slice(&len.to_le_bytes());
    buf.extend_from_slice(bytes);
    Ok(())
}

fn read_u32_checked(buf: &[u8], pos: &mut usize) -> IoResult<u32> {
    if *pos + 4 > buf.len() {
        return Err(IoError::InvalidInput("truncated SST resource".to_string()));
    }
    let val = u32::from_le_bytes(buf[*pos..*pos + 4].try_into().unwrap());
    *pos += 4;
    Ok(val)
}

fn read_u64_checked(buf: &[u8], pos: &mut usize) -> IoResult<u64> {
    if *pos + 8 > buf.len() {
        return Err(IoError::InvalidInput("truncated SST resource".to_string()));
    }
    let val = u64::from_le_bytes(buf[*pos..*pos + 8].try_into().unwrap());
    *pos += 8;
    Ok(val)
}

fn read_len_prefixed(buf: &[u8], pos: &mut usize) -> IoResult<Vec<u8>> {
    let len = read_u32_checked(buf, pos)? as usize;
    let end = pos
        .checked_add(len)
        .ok_or_else(|| IoError::InvalidInput("SST key length overflow".to_string()))?;
    if end > buf.len() {
        return Err(IoError::InvalidInput("truncated SST resource".to_string()));
    }
    let out = buf[*pos..end].to_vec();
    *pos = end;
    Ok(out)
}

impl<E: Environment> SstTable<E> {
    fn load(env: &mut E, id: u64, path: String) -> IoResult<Self> {
        let file = env.open_file(&path)?;
        let len = file.len()?;
        if len < (SST_HEADER_SIZE + SST_FOOTER_SIZE) as u64 {
            return Err(IoError::InvalidInput(format!(
                "SST table {id} too small ({len} bytes)"
            )));
        }
        let mut header = [0u8; SST_HEADER_SIZE];
        file.read_exact_at(0, &mut header)?;
        let magic = u32::from_le_bytes(header[0..4].try_into().unwrap());
        let version = u32::from_le_bytes(header[4..8].try_into().unwrap());
        if magic != SST_MAGIC {
            return Err(IoError::InvalidInput(format!(
                "invalid SST magic in table {id}"
            )));
        }
        if version != SST_VERSION {
            return Err(IoError::InvalidInput(format!(
                "unsupported SST version {version} in table {id}"
            )));
        }

        let footer_offset = len - SST_FOOTER_SIZE as u64;
        let mut footer = [0u8; SST_FOOTER_SIZE];
        file.read_exact_at(footer_offset, &mut footer)?;
        let footer_magic = u32::from_le_bytes(footer[0..4].try_into().unwrap());
        let block_count = u32::from_le_bytes(footer[4..8].try_into().unwrap()) as usize;
        let entry_count = u64::from_le_bytes(footer[8..16].try_into().unwrap());
        let index_offset = u64::from_le_bytes(footer[16..24].try_into().unwrap());
        let index_len = u64::from_le_bytes(footer[24..32].try_into().unwrap());
        let bloom_offset = u64::from_le_bytes(footer[32..40].try_into().unwrap());
        let bloom_len = u64::from_le_bytes(footer[40..48].try_into().unwrap());
        let stored_meta_crc = u32::from_le_bytes(footer[48..52].try_into().unwrap());
        let stored_footer_crc = u32::from_le_bytes(footer[52..56].try_into().unwrap());

        if footer_magic != SST_FOOTER_MAGIC {
            return Err(IoError::InvalidInput(format!(
                "invalid SST footer magic in table {id}"
            )));
        }
        if crc32c(&footer[..52]) != stored_footer_crc {
            return Err(IoError::InvalidInput(format!(
                "SST footer CRC32C mismatch in table {id}"
            )));
        }
        let expected_index_end = index_offset
            .checked_add(index_len)
            .ok_or_else(|| IoError::InvalidInput("SST index offset overflow".to_string()))?;
        let expected_bloom_end = bloom_offset
            .checked_add(bloom_len)
            .ok_or_else(|| IoError::InvalidInput("SST bloom offset overflow".to_string()))?;
        if expected_index_end != footer_offset
            || expected_bloom_end != index_offset
            || bloom_offset < SST_HEADER_SIZE as u64
        {
            return Err(IoError::InvalidInput(format!(
                "invalid SST section offsets in table {id}"
            )));
        }
        let bloom_len_usize = usize::try_from(bloom_len)
            .map_err(|_| IoError::InvalidInput("SST bloom too large".to_string()))?;
        let index_len_usize = usize::try_from(index_len)
            .map_err(|_| IoError::InvalidInput("SST index too large".to_string()))?;
        let mut bloom = vec![0u8; bloom_len_usize];
        if bloom_len_usize > 0 {
            file.read_exact_at(bloom_offset, &mut bloom)?;
        }
        let mut index = vec![0u8; index_len_usize];
        if index_len_usize > 0 {
            file.read_exact_at(index_offset, &mut index)?;
        }
        let mut meta_hasher = Crc32c::new();
        meta_hasher.update(&bloom);
        meta_hasher.update(&index);
        if meta_hasher.finalize() != stored_meta_crc {
            return Err(IoError::InvalidInput(format!(
                "SST metadata CRC32C mismatch in table {id}"
            )));
        }

        let mut blocks = Vec::with_capacity(block_count.min(1024));
        let mut pos = 0usize;
        for _ in 0..block_count {
            let first_key = read_len_prefixed(&index, &mut pos)?;
            let last_key = read_len_prefixed(&index, &mut pos)?;
            let offset = read_u64_checked(&index, &mut pos)?;
            let block_len = read_u32_checked(&index, &mut pos)?;
            let crc = read_u32_checked(&index, &mut pos)?;
            if first_key > last_key {
                return Err(IoError::InvalidInput(format!(
                    "unsorted SST block keys in table {id}"
                )));
            }
            if let Some(prev) = blocks.last() {
                let prev: &BlockMeta = prev;
                if first_key <= prev.last_key {
                    return Err(IoError::InvalidInput(format!(
                        "overlapping SST blocks in table {id}"
                    )));
                }
            }
            let end = offset
                .checked_add(block_len as u64)
                .ok_or_else(|| IoError::InvalidInput("SST block offset overflow".to_string()))?;
            if block_len == 0 || offset < SST_HEADER_SIZE as u64 || end > bloom_offset {
                return Err(IoError::InvalidInput(format!(
                    "invalid SST block bounds in table {id}"
                )));
            }
            blocks.push(BlockMeta {
                first_key,
                last_key,
                offset,
                len: block_len,
                crc,
            });
        }
        if pos != index.len() {
            return Err(IoError::InvalidInput(format!(
                "trailing bytes in SST index of table {id}"
            )));
        }

        Ok(Self {
            id,
            path,
            file,
            blocks,
            bloom,
            entry_count,
        })
    }

    fn read_block_into(&self, idx: usize, buf: &mut Vec<u8>) -> IoResult<()> {
        let meta = self
            .blocks
            .get(idx)
            .ok_or_else(|| IoError::InvalidInput("SST block index out of range".to_string()))?;
        buf.resize(meta.len as usize, 0);
        self.file.read_exact_at(meta.offset, buf)?;
        if crc32c(buf) != meta.crc {
            return Err(IoError::InvalidInput(format!(
                "SST block CRC32C mismatch in table {} (block {idx})",
                self.id
            )));
        }
        Ok(())
    }

    fn read_block_buf(&self, idx: usize) -> IoResult<Vec<u8>> {
        let mut buf = Vec::new();
        self.read_block_into(idx, &mut buf)?;
        Ok(buf)
    }

    fn parse_block_entries<F: FnMut(&[u8], Option<&[u8]>)>(
        &self,
        buf: &[u8],
        mut on_entry: F,
    ) -> IoResult<()> {
        let entries = parse_block_spans(self.id, buf)?;
        for entry in entries {
            let key_start = entry.key_start as usize;
            let key_end = key_start + entry.key_len as usize;
            let val_end = key_end + entry.val_len as usize;
            let key = &buf[key_start..key_end];
            let value = if entry.tombstone {
                None
            } else {
                Some(&buf[key_end..val_end])
            };
            on_entry(key, value);
        }
        Ok(())
    }

    fn read_block(&self, idx: usize) -> IoResult<Vec<(Vec<u8>, Option<Vec<u8>>)>> {
        let buf = self.read_block_buf(idx)?;
        let mut entries: Vec<(Vec<u8>, Option<Vec<u8>>)> = Vec::new();
        self.parse_block_entries(&buf, |key, value| {
            entries.push((key.to_vec(), value.map(|v| v.to_vec())));
        })?;
        Ok(entries)
    }

    fn overlaps(&self, start: &[u8], end: &[u8]) -> bool {
        if start >= end || self.blocks.is_empty() {
            return false;
        }
        self.blocks
            .last()
            .is_some_and(|last| last.last_key.as_slice() >= start)
            && self
                .blocks
                .first()
                .is_some_and(|first| first.first_key.as_slice() < end)
    }

    /// Returns `None` when the key is absent from this table, or `Some(option)` where
    /// `option` is `None` for a tombstone and `Some(value)` for a live value.
    #[cfg(test)]
    fn get_entry(&self, key: &[u8]) -> IoResult<Option<Option<Vec<u8>>>> {
        let cache = SstBlockCache::disabled();
        self.get_entry_cached(key, &cache)
    }

    fn get_entry_cached(
        &self,
        key: &[u8],
        cache: &SstBlockCache,
    ) -> IoResult<Option<Option<Vec<u8>>>> {
        if !bloom_may_contain(&self.bloom, key) || self.blocks.is_empty() {
            return Ok(None);
        }
        let idx = self
            .blocks
            .partition_point(|b| b.first_key.as_slice() <= key);
        if idx == 0 {
            return Ok(None);
        }
        let meta = &self.blocks[idx - 1];
        if key > meta.last_key.as_slice() {
            return Ok(None);
        }
        let block = cache.get_block(self, idx - 1)?;
        let pos = block
            .entries
            .partition_point(|entry| block.key(entry) < key);
        let entry = block
            .entries
            .get(pos)
            .filter(|entry| block.key(entry) == key);
        Ok(entry.map(|entry| block.value(entry).map(|v| v.to_vec())))
    }

    fn scan_range(
        &self,
        start: &[u8],
        end: &[u8],
    ) -> IoResult<Vec<(Vec<u8>, Option<Vec<u8>>)>> {
        let cache = SstBlockCache::disabled();
        self.scan_range_cached(start, end, &cache)
    }

    fn scan_range_cached(
        &self,
        start: &[u8],
        end: &[u8],
        cache: &SstBlockCache,
    ) -> IoResult<Vec<(Vec<u8>, Option<Vec<u8>>)>> {
        if start >= end {
            return Ok(Vec::new());
        }
        let mut out = Vec::new();
        for (idx, meta) in self.blocks.iter().enumerate() {
            if meta.last_key.as_slice() < start {
                continue;
            }
            if meta.first_key.as_slice() >= end {
                break;
            }
            let block = cache.get_block(self, idx)?;
            let first = block
                .entries
                .partition_point(|entry| block.key(entry) < start);
            for entry in &block.entries[first..] {
                let key = block.key(entry);
                if key >= end {
                    break;
                }
                out.push((key.to_vec(), block.value(entry).map(|v| v.to_vec())));
            }
        }
        Ok(out)
    }

    /// Verifies every block checksum, block key range metadata, and entry count.
    fn verify_all(&self) -> IoResult<u64> {
        let mut total = 0u64;
        for (idx, meta) in self.blocks.iter().enumerate() {
            let entries = self.read_block(idx)?;
            if entries.is_empty() {
                return Err(IoError::InvalidInput(format!(
                    "empty SST block {idx} in table {}",
                    self.id
                )));
            }
            if entries.first().map(|(k, _)| k) != Some(&meta.first_key)
                || entries.last().map(|(k, _)| k) != Some(&meta.last_key)
            {
                return Err(IoError::InvalidInput(format!(
                    "SST block key range mismatch in table {} (block {idx})",
                    self.id
                )));
            }
            total += entries.len() as u64;
        }
        if total != self.entry_count {
            return Err(IoError::InvalidInput(format!(
                "SST entry count mismatch in table {}: footer {} != blocks {}",
                self.id, self.entry_count, total
            )));
        }
        Ok(total)
    }
}

struct SstWriter<F: StorageFile> {
    file: F,
    offset: u64,
    write_buf: Vec<u8>,
    block_buf: Vec<u8>,
    block_first: Option<Vec<u8>>,
    block_last: Option<Vec<u8>>,
    blocks: Vec<BlockMeta>,
    bloom: Vec<u8>,
    entry_count: u64,
}

impl<F: StorageFile> SstWriter<F> {
    fn new(mut file: F, upper_entries: u64) -> IoResult<Self> {
        file.set_len(0)?;
        let mut header = [0u8; SST_HEADER_SIZE];
        header[0..4].copy_from_slice(&SST_MAGIC.to_le_bytes());
        header[4..8].copy_from_slice(&SST_VERSION.to_le_bytes());
        file.write_all_at(0, &header)?;
        Ok(Self {
            file,
            offset: SST_HEADER_SIZE as u64,
            write_buf: Vec::with_capacity(256 * 1024),
            block_buf: Vec::with_capacity(BLOCK_TARGET_BYTES),
            block_first: None,
            block_last: None,
            blocks: Vec::new(),
            bloom: bloom_new(upper_entries)?,
            entry_count: 0,
        })
    }

    fn append_output(&mut self, bytes: &[u8]) -> IoResult<()> {
        self.write_buf.extend_from_slice(bytes);
        self.offset += bytes.len() as u64;
        if self.write_buf.len() >= 256 * 1024 {
            self.flush_output()?;
        }
        Ok(())
    }

    fn flush_output(&mut self) -> IoResult<()> {
        if self.write_buf.is_empty() {
            return Ok(());
        }
        let start = self.offset - self.write_buf.len() as u64;
        self.file.write_all_at(start, &self.write_buf)?;
        self.write_buf.clear();
        Ok(())
    }

    fn flush_block(&mut self) -> IoResult<()> {
        if self.block_buf.is_empty() {
            return Ok(());
        }
        let len = u32::try_from(self.block_buf.len())
            .map_err(|_| IoError::InvalidInput("SST block too large".to_string()))?;
        let crc = crc32c(&self.block_buf);
        let block_offset = self.offset;
        let block = std::mem::take(&mut self.block_buf);
        self.append_output(&block)?;
        self.block_buf = block;
        assert!(
            self.block_first.is_some() && self.block_last.is_some(),
            "non-empty SST block must have first and last keys"
        );
        let first_key = self.block_first.take().unwrap();
        let last_key = self.block_last.take().unwrap();
        assert!(
            first_key <= last_key,
            "SST block first key must not exceed its last key"
        );
        self.blocks.push(BlockMeta {
            first_key,
            last_key,
            offset: block_offset,
            len,
            crc,
        });
        self.block_buf.clear();
        Ok(())
    }

    fn add_entry(&mut self, key: &[u8], value: Option<&[u8]>) -> IoResult<()> {
        let key_len = u32::try_from(key.len())
            .map_err(|_| IoError::InvalidInput("SST key exceeds u32::MAX".to_string()))?;
        let val_bytes = value.unwrap_or(&[]);
        let val_len = u32::try_from(val_bytes.len())
            .map_err(|_| IoError::InvalidInput("SST value exceeds u32::MAX".to_string()))?;
        let entry_len = 9usize
            .checked_add(key.len())
            .and_then(|n| n.checked_add(val_bytes.len()))
            .ok_or_else(|| IoError::InvalidInput("SST entry length overflow".to_string()))?;
        if !self.block_buf.is_empty()
            && self.block_buf.len().saturating_add(entry_len) > BLOCK_TARGET_BYTES
        {
            self.flush_block()?;
        }
        if self.block_buf.is_empty() {
            self.block_first = Some(key.to_vec());
            self.block_last = Some(key.to_vec());
        } else {
            if let Some(previous) = &self.block_last {
                assert!(
                    previous.as_slice() < key,
                    "SST writer keys must be strictly increasing"
                );
            }
            if let Some(last) = &mut self.block_last {
                last.clear();
                last.extend_from_slice(key);
            } else {
                self.block_last = Some(key.to_vec());
            }
        }
        self.block_buf.push(if value.is_some() {
            SST_ENTRY_PUT
        } else {
            SST_ENTRY_TOMBSTONE
        });
        self.block_buf.extend_from_slice(&key_len.to_le_bytes());
        self.block_buf.extend_from_slice(&val_len.to_le_bytes());
        self.block_buf.extend_from_slice(key);
        self.block_buf.extend_from_slice(val_bytes);
        self.entry_count += 1;
        bloom_add(&mut self.bloom, key);
        Ok(())
    }

    fn added_entry_count(&self) -> u64 {
        self.entry_count
    }

    fn estimated_bytes(&self) -> u64 {
        self.offset + self.block_buf.len() as u64
    }

    fn finish(mut self) -> IoResult<u64> {
        self.flush_block()?;
        let bloom_offset = self.offset;
        let bloom_len = self.bloom.len() as u64;
        let bloom = std::mem::take(&mut self.bloom);
        self.append_output(&bloom)?;

        let mut index = Vec::new();
        for block in &self.blocks {
            write_len_prefixed(&mut index, &block.first_key)?;
            write_len_prefixed(&mut index, &block.last_key)?;
            index.extend_from_slice(&block.offset.to_le_bytes());
            index.extend_from_slice(&block.len.to_le_bytes());
            index.extend_from_slice(&block.crc.to_le_bytes());
        }
        let index_offset = self.offset;
        let index_len = index.len() as u64;
        self.append_output(&index)?;

        let block_count = u32::try_from(self.blocks.len())
            .map_err(|_| IoError::InvalidInput("too many SST blocks".to_string()))?;
        let mut meta_hasher = Crc32c::new();
        meta_hasher.update(&bloom);
        meta_hasher.update(&index);
        let meta_crc = meta_hasher.finalize();

        let mut footer = [0u8; SST_FOOTER_SIZE];
        footer[0..4].copy_from_slice(&SST_FOOTER_MAGIC.to_le_bytes());
        footer[4..8].copy_from_slice(&block_count.to_le_bytes());
        footer[8..16].copy_from_slice(&self.entry_count.to_le_bytes());
        footer[16..24].copy_from_slice(&index_offset.to_le_bytes());
        footer[24..32].copy_from_slice(&index_len.to_le_bytes());
        footer[32..40].copy_from_slice(&bloom_offset.to_le_bytes());
        footer[40..48].copy_from_slice(&bloom_len.to_le_bytes());
        footer[48..52].copy_from_slice(&meta_crc.to_le_bytes());
        let footer_crc = crc32c(&footer[..52]);
        footer[52..56].copy_from_slice(&footer_crc.to_le_bytes());
        self.append_output(&footer)?;
        self.flush_output()?;
        self.file.sync_all()?;
        Ok(self.entry_count)
    }
}

struct SstIter<'a, E: Environment> {
    table: &'a SstTable<E>,
    next_block: usize,
    entries: std::vec::IntoIter<(Vec<u8>, Option<Vec<u8>>)>,
}

impl<'a, E: Environment> SstIter<'a, E> {
    fn new(table: &'a SstTable<E>) -> Self {
        Self {
            table,
            next_block: 0,
            entries: Vec::new().into_iter(),
        }
    }

    fn next_entry(&mut self) -> IoResult<Option<(Vec<u8>, Option<Vec<u8>>)>> {
        loop {
            if let Some(entry) = self.entries.next() {
                return Ok(Some(entry));
            }
            if self.next_block >= self.table.blocks.len() {
                return Ok(None);
            }
            let block = self.table.read_block(self.next_block)?;
            self.next_block += 1;
            self.entries = block.into_iter();
        }
    }
}

fn write_flush_sst<E: Environment>(
    env: &mut E,
    prefix: &str,
    id: u64,
    memtable: &BTreeMap<MemKey, Option<Vec<u8>>>,
) -> IoResult<(SstTable<E>, u64)> {
    let tmp = sst_tmp_path(prefix, id);
    let final_path = sst_path(prefix, id);
    let file = env.open_file(&tmp)?;
    let upper_entries = memtable.len() as u64;
    let mut writer = SstWriter::new(file, upper_entries)?;
    for (key, value) in memtable {
        writer.add_entry(key.as_slice(), value.as_deref())?;
    }
    let written = writer.finish()?;
    assert!(written <= upper_entries);
    env.rename_file(&tmp, &final_path)?;
    let table = SstTable::load(env, id, final_path)?;
    Ok((table, written))
}

fn finish_sst_writer<E: Environment>(
    env: &mut E,
    prefix: &str,
    id: u64,
    writer: SstWriter<E::File>,
) -> IoResult<(SstTable<E>, u64)> {
    let tmp = sst_tmp_path(prefix, id);
    let final_path = sst_path(prefix, id);
    let total_entries = writer.finish()?;
    env.rename_file(&tmp, &final_path)?;
    let table = SstTable::load(env, id, final_path)?;
    Ok((table, total_entries))
}

/// Merges a contiguous range of SSTs (ordered oldest -> newest) into one or more
/// live/tombstone-preserving output tables. `drop_tombstones` must only be true when
/// the merged range starts at the oldest active table.
fn merge_sstables<E: Environment>(
    env: &mut E,
    prefix: &str,
    next_id: &mut u64,
    tables: &[&SstTable<E>],
    drop_tombstones: bool,
    max_output_bytes: Option<u64>,
) -> IoResult<(Vec<SstTable<E>>, u64)> {
    let upper_entries: u64 = tables.iter().map(|t| t.entry_count).sum();
    let mut iters: Vec<SstIter<'_, E>> = tables.iter().copied().map(SstIter::new).collect();
    let mut current: Vec<Option<(Vec<u8>, Option<Vec<u8>>)>> = Vec::with_capacity(iters.len());
    for iter in &mut iters {
        current.push(iter.next_entry()?);
    }

    let mut outputs: Vec<SstTable<E>> = Vec::new();
    let mut writer: Option<(u64, SstWriter<E::File>)> = None;
    let mut written = 0u64;

    loop {
        let min_key = current
            .iter()
            .filter_map(|entry| entry.as_ref().map(|(k, _)| k.clone()))
            .min();
        let Some(min_key) = min_key else {
            break;
        };
        // Newest table wins for equal keys.
        let mut newest_value: Option<Option<Vec<u8>>> = None;
        for idx in 0..current.len() {
            if current[idx]
                .as_ref()
                .is_some_and(|(key, _)| key == &min_key)
            {
                newest_value = current[idx].as_ref().map(|(_, value)| value.clone());
            }
        }
        for idx in 0..current.len() {
            if current[idx]
                .as_ref()
                .is_some_and(|(key, _)| key == &min_key)
            {
                current[idx] = iters[idx].next_entry()?;
            }
        }
        let value = newest_value.flatten();
        if value.is_none() && drop_tombstones {
            continue;
        }
        if let Some((_, active_writer)) = &writer {
            if max_output_bytes.is_some_and(|max| {
                max > 0
                    && active_writer.added_entry_count() > 0
                    && active_writer.estimated_bytes() >= max
            }) {
                let (id, finished) = writer.take().expect("active SST writer present");
                let (table, count) = finish_sst_writer(env, prefix, id, finished)?;
                assert_eq!(count, table.entry_count);
                outputs.push(table);
            }
        }
        if writer.is_none() {
            let id = *next_id;
            *next_id = next_id
                .checked_add(1)
                .ok_or_else(|| IoError::InvalidInput("LSM sst id overflow".to_string()))?;
            let tmp = sst_tmp_path(prefix, id);
            let file = env.open_file(&tmp)?;
            writer = Some((id, SstWriter::new(file, upper_entries)?));
        }
        let active_writer = &mut writer.as_mut().expect("SST writer initialized").1;
        active_writer.add_entry(&min_key, value.as_deref())?;
        written += 1;
    }

    if let Some((id, finished)) = writer.take() {
        let (table, count) = finish_sst_writer(env, prefix, id, finished)?;
        assert_eq!(count, table.entry_count);
        outputs.push(table);
    }
    assert!(written <= upper_entries);
    Ok((outputs, written))
}

/// Transaction isolation level for SQL and storage transactions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default)]
pub enum IsolationLevel {
    /// Each statement reads the latest committed state; concurrent writers commit last-writer-wins.
    #[default]
    ReadCommitted,
    /// The transaction reads from a transaction-start snapshot and aborts on write conflicts.
    RepeatableRead,
    /// Snapshot reads plus first-committer-wins write conflict detection (40001 on conflict).
    Serializable,
}

impl IsolationLevel {
    pub fn as_str(self) -> &'static str {
        match self {
            IsolationLevel::ReadCommitted => "read committed",
            IsolationLevel::RepeatableRead => "repeatable read",
            IsolationLevel::Serializable => "serializable",
        }
    }
}

#[derive(Debug, Clone)]
struct TxnEntry {
    value: Option<Vec<u8>>,
    /// Committed value for this key when the transaction first wrote it.
    first_base: Option<Vec<u8>>,
    /// True while `first_base` can be resolved from the unchanged committed base.
    /// Resolved before any concurrent commit applies while a transaction is active.
    base_deferred: bool,
}

/// Transaction-local staged writes moved out for schema commit rebasing.
/// Keys use the inline [`MemKey`] representation so commits can move them
/// directly into the memtable without re-allocating or copying key bytes.
#[derive(Debug, Default)]
pub struct TransactionOverlay {
    entries: BTreeMap<MemKey, TxnEntry>,
}

impl TransactionOverlay {
    pub fn new() -> Self {
        Self {
            entries: BTreeMap::new(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn get(&self, key: &[u8]) -> Option<&Option<Vec<u8>>> {
        self.entries.get(key).map(|entry| &entry.value)
    }

    pub fn keys(&self) -> impl Iterator<Item = &[u8]> {
        self.entries.keys().map(MemKey::as_slice)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&[u8], &Option<Vec<u8>>)> {
        self.entries
            .iter()
            .map(|(key, entry)| (key.as_slice(), &entry.value))
    }

    pub fn insert(&mut self, key: Vec<u8>, value: Option<Vec<u8>>) {
        match self.entries.entry(MemKey::from_vec(key)) {
            std::collections::btree_map::Entry::Occupied(mut entry) => {
                entry.get_mut().value = value;
            }
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(TxnEntry {
                    value,
                    first_base: None,
                    base_deferred: false,
                });
            }
        }
    }

    fn into_map(self) -> BTreeMap<Vec<u8>, Option<Vec<u8>>> {
        self.entries
            .into_iter()
            .map(|(key, entry)| (key.to_vec(), entry.value))
            .collect()
    }
}

impl From<BTreeMap<Vec<u8>, Option<Vec<u8>>>> for TransactionOverlay {
    fn from(overlay: BTreeMap<Vec<u8>, Option<Vec<u8>>>) -> Self {
        let mut entries = BTreeMap::new();
        for (key, value) in overlay {
            entries.insert(
                MemKey::from_vec(key),
                TxnEntry {
                    value,
                    first_base: None,
                    base_deferred: false,
                },
            );
        }
        Self { entries }
    }
}

#[derive(Debug)]
struct StoreTxn {
    overlay: BTreeMap<MemKey, TxnEntry>,
    savepoints: Vec<(String, BTreeMap<MemKey, TxnEntry>)>,
    isolation: IsolationLevel,
    snapshot_version: Option<u64>,
    aborted: bool,
    started: bool,
    /// First bases retained for keys whose overlay was moved out for commit rebasing.
    detached_bases: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
}

impl StoreTxn {
    fn new(isolation: IsolationLevel, snapshot_version: Option<u64>) -> Self {
        Self {
            overlay: BTreeMap::new(),
            savepoints: Vec::new(),
            isolation,
            snapshot_version,
            aborted: false,
            started: false,
            detached_bases: BTreeMap::new(),
        }
    }
}

/// Old committed value for every key changed by one atomic commit.
#[derive(Debug)]
struct CommitRecord {
    version: u64,
    changes: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
}

/// Batch staging handle for writes within one transaction overlay.
pub struct TransactionStage<'a> {
    txn: &'a mut StoreTxn,
}

impl TransactionStage<'_> {
    fn set_value(entry: &mut TxnEntry, value: Option<&[u8]>) {
        match (value, entry.value.as_mut()) {
            (Some(value), Some(old)) => {
                old.clear();
                old.extend_from_slice(value);
            }
            (Some(value), None) => entry.value = Some(value.to_vec()),
            (None, _) => entry.value = None,
        }
    }

    /// Inserts or replaces a key, reusing the existing value buffer when present.
    pub fn put(&mut self, key: &[u8], value: Option<&[u8]>) {
        if let Some(entry) = self.txn.overlay.get_mut(key) {
            Self::set_value(entry, value);
        } else {
            self.txn.overlay.insert(
                MemKey::from_slice(key),
                TxnEntry {
                    value: value.map(|v| v.to_vec()),
                    first_base: None,
                    base_deferred: true,
                },
            );
        }
    }

    /// Inserts a key using a single tree lookup, updating in place if it exists.
    pub fn insert(&mut self, key: &[u8], value: Option<&[u8]>) {
        match self.txn.overlay.entry(MemKey::from_slice(key)) {
            std::collections::btree_map::Entry::Occupied(mut entry) => {
                Self::set_value(entry.get_mut(), value);
            }
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(TxnEntry {
                    value: value.map(|v| v.to_vec()),
                    first_base: None,
                    base_deferred: true,
                });
            }
        }
    }
}

pub struct LsmStore<E: Environment> {
    prefix: String,
    checkpoint_lsn: u64,
    wal_generation: u64,
    next_sst_id: u64,
    config: LsmConfig,
    unsynced_frames: u64,
    auto_flush_threshold_bytes: Option<usize>,
    memtable_bytes: usize,
    memtable: BTreeMap<MemKey, Option<Vec<u8>>>,
    memtable_bloom: Vec<u8>,
    tables: Vec<SstTable<E>>, // oldest -> newest
    block_cache: SstBlockCache,
    wal: Option<Wal<E>>,
    txns: BTreeMap<u64, StoreTxn>,
    active_session: u64,
    commit_version: u64,
    commit_history: Vec<CommitRecord>,
    /// Monotonic counter of visible key/overlay mutations, used by schema caches
    /// to detect when a cached lookup may be stale.
    mutation_epoch: u64,
    /// When enabled, every appended WAL frame is also recorded here for
    /// synchronous replication by an edge adapter.
    wal_capture: Option<Vec<WalFrame>>,
}

impl<E: Environment> std::fmt::Debug for LsmStore<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LsmStore")
            .field("prefix", &self.prefix)
            .field("checkpoint_lsn", &self.checkpoint_lsn)
            .field("wal_generation", &self.wal_generation)
            .field("memtable_len", &self.memtable.len())
            .field(
                "sst_ids",
                &self.tables.iter().map(|t| t.id).collect::<Vec<_>>(),
            )
            .finish()
    }
}

fn decode_wal_payload(payload: &[u8]) -> IoResult<Vec<BatchOp>> {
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
            Ok(vec![op])
        }
        OP_BATCH => {
            if payload.len() < 5 {
                return Err(IoError::InvalidInput("truncated BATCH frame".to_string()));
            }
            let count = u32::from_le_bytes(payload[1..5].try_into().unwrap()) as usize;
            let mut pos = 5usize;
            let mut ops = Vec::with_capacity(count.min(1024));
            for _ in 0..count {
                if pos >= payload.len() {
                    return Err(IoError::InvalidInput("truncated BATCH frame".to_string()));
                }
                let (op, consumed) = parse_single_op(&payload[pos..])?;
                ops.push(op);
                pos += consumed;
            }
            if pos != payload.len() {
                return Err(IoError::InvalidInput(
                    "trailing bytes in BATCH frame".to_string(),
                ));
            }
            Ok(ops)
        }
        other => Err(IoError::InvalidInput(format!(
            "unknown WAL mutation tag: {other:#x}"
        ))),
    }
}

const MEMKEY_INLINE: usize = 28;

/// Ordered memtable key with an inline copy of the first 28 bytes so the common
/// short keys compare without per-comparison `memcmp` calls or pointer chasing.
#[derive(Debug, Clone)]
struct MemKey {
    bytes: [u8; MEMKEY_INLINE],
    len: u8,
    long: Option<Box<Vec<u8>>>,
}

impl Borrow<[u8]> for MemKey {
    #[inline(always)]
    fn borrow(&self) -> &[u8] {
        self.as_slice()
    }
}

impl MemKey {
    #[inline(always)]
    fn from_slice(bytes: &[u8]) -> Self {
        let mut inline = [0u8; MEMKEY_INLINE];
        let n = bytes.len().min(MEMKEY_INLINE);
        inline[..n].copy_from_slice(&bytes[..n]);
        let long = if bytes.len() > MEMKEY_INLINE {
            Some(Box::new(bytes.to_vec()))
        } else {
            None
        };
        Self {
            bytes: inline,
            len: n as u8,
            long,
        }
    }

    #[inline]
    fn from_vec(bytes: Vec<u8>) -> Self {
        let mut inline = [0u8; MEMKEY_INLINE];
        let n = bytes.len().min(MEMKEY_INLINE);
        inline[..n].copy_from_slice(&bytes[..n]);
        let long = if bytes.len() > MEMKEY_INLINE {
            Some(Box::new(bytes))
        } else {
            None
        };
        Self {
            bytes: inline,
            len: n as u8,
            long,
        }
    }

    #[inline(always)]
    fn as_slice(&self) -> &[u8] {
        match &self.long {
            Some(bytes) => bytes.as_slice(),
            None => &self.bytes[..self.len as usize],
        }
    }

    #[inline]
    fn to_vec(&self) -> Vec<u8> {
        self.as_slice().to_vec()
    }
}

impl PartialEq for MemKey {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == std::cmp::Ordering::Equal
    }
}

impl Eq for MemKey {}

impl PartialOrd for MemKey {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for MemKey {
    #[inline(always)]
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        let a = &self.bytes;
        let b = &other.bytes;
        let a0 = u64::from_be_bytes(a[0..8].try_into().unwrap());
        let b0 = u64::from_be_bytes(b[0..8].try_into().unwrap());
        if a0 != b0 {
            return a0.cmp(&b0);
        }
        let a1 = u64::from_be_bytes(a[8..16].try_into().unwrap());
        let b1 = u64::from_be_bytes(b[8..16].try_into().unwrap());
        if a1 != b1 {
            return a1.cmp(&b1);
        }
        let a2 = u64::from_be_bytes(a[16..24].try_into().unwrap());
        let b2 = u64::from_be_bytes(b[16..24].try_into().unwrap());
        if a2 != b2 {
            return a2.cmp(&b2);
        }
        let a3 = u32::from_be_bytes(a[24..28].try_into().unwrap());
        let b3 = u32::from_be_bytes(b[24..28].try_into().unwrap());
        if a3 != b3 {
            return a3.cmp(&b3);
        }
        match (&self.long, &other.long) {
            (Some(x), Some(y)) => x[MEMKEY_INLINE..].cmp(&y[MEMKEY_INLINE..]),
            (None, None) => self.len.cmp(&other.len),
            (None, Some(_)) => std::cmp::Ordering::Less,
            (Some(_), None) => std::cmp::Ordering::Greater,
        }
    }
}

fn memtable_get<'a>(
    memtable: &'a BTreeMap<MemKey, Option<Vec<u8>>>,
    key: &[u8],
) -> Option<&'a Option<Vec<u8>>> {
    memtable.get(&MemKey::from_slice(key))
}

fn validate_encoded_batch(payload: &[u8]) -> IoResult<usize> {
    if payload.is_empty() {
        return Err(IoError::InvalidInput("empty encoded batch".to_string()));
    }
    if payload[0] != OP_BATCH {
        return Err(IoError::InvalidInput(format!(
            "expected OP_BATCH payload, got {:#x}",
            payload[0]
        )));
    }
    if payload.len() < 5 {
        return Err(IoError::InvalidInput("truncated BATCH frame".to_string()));
    }
    let count = u32::from_le_bytes(payload[1..5].try_into().unwrap()) as usize;
    let mut pos = 5usize;
    for _ in 0..count {
        let tag = *payload.get(pos).ok_or_else(|| {
            IoError::InvalidInput("truncated BATCH op tag".to_string())
        })?;
        match tag {
            OP_PUT => {
                if pos + 9 > payload.len() {
                    return Err(IoError::InvalidInput("truncated PUT frame".to_string()));
                }
                let key_len = u32::from_le_bytes(payload[pos + 1..pos + 5].try_into().unwrap()) as usize;
                let val_len = u32::from_le_bytes(payload[pos + 5..pos + 9].try_into().unwrap()) as usize;
                let total = 9usize
                    .checked_add(key_len)
                    .and_then(|n| n.checked_add(val_len))
                    .ok_or_else(|| IoError::InvalidInput("PUT frame length overflow".to_string()))?;
                if pos + total > payload.len() {
                    return Err(IoError::InvalidInput("truncated PUT frame".to_string()));
                }
                pos += total;
            }
            OP_DELETE => {
                if pos + 5 > payload.len() {
                    return Err(IoError::InvalidInput("truncated DELETE frame".to_string()));
                }
                let key_len = u32::from_le_bytes(payload[pos + 1..pos + 5].try_into().unwrap()) as usize;
                let total = 5usize
                    .checked_add(key_len)
                    .ok_or_else(|| IoError::InvalidInput("DELETE frame length overflow".to_string()))?;
                if pos + total > payload.len() {
                    return Err(IoError::InvalidInput("truncated DELETE frame".to_string()));
                }
                pos += total;
            }
            OP_DELETE_RANGE => {
                if pos + 9 > payload.len() {
                    return Err(IoError::InvalidInput("truncated DELETE_RANGE frame".to_string()));
                }
                let start_len = u32::from_le_bytes(payload[pos + 1..pos + 5].try_into().unwrap()) as usize;
                let end_len = u32::from_le_bytes(payload[pos + 5..pos + 9].try_into().unwrap()) as usize;
                let total = 9usize
                    .checked_add(start_len)
                    .and_then(|n| n.checked_add(end_len))
                    .ok_or_else(|| IoError::InvalidInput("DELETE_RANGE frame length overflow".to_string()))?;
                if pos + total > payload.len() {
                    return Err(IoError::InvalidInput("truncated DELETE_RANGE frame".to_string()));
                }
                pos += total;
            }
            other => {
                return Err(IoError::InvalidInput(format!(
                    "unknown WAL mutation tag: {other:#x}"
                )))
            }
        }
    }
    if pos != payload.len() {
        return Err(IoError::InvalidInput("trailing bytes in BATCH frame".to_string()));
    }
    Ok(count)
}

fn entry_bytes(key: &[u8], value: &Option<Vec<u8>>) -> usize {
    key.len() + value.as_ref().map_or(0, |v| v.len())
}

fn memtable_set(
    memtable: &mut BTreeMap<MemKey, Option<Vec<u8>>>,
    memtable_bytes: &mut usize,
    bloom: &mut [u8],
    key: MemKey,
    value: Option<Vec<u8>>,
) {
    match memtable.entry(key) {
        std::collections::btree_map::Entry::Occupied(mut entry) => {
            *memtable_bytes = memtable_bytes.saturating_sub(entry_bytes(entry.key().as_slice(), entry.get()));
            *memtable_bytes = memtable_bytes.saturating_add(entry_bytes(entry.key().as_slice(), &value));
            *entry.get_mut() = value;
        }
        std::collections::btree_map::Entry::Vacant(entry) => {
            memtable_bloom_add(bloom, entry.key().as_slice());
            *memtable_bytes = memtable_bytes.saturating_add(entry_bytes(entry.key().as_slice(), &value));
            entry.insert(value);
        }
    }
}

fn apply_op(
    memtable: &mut BTreeMap<MemKey, Option<Vec<u8>>>,
    memtable_bytes: &mut usize,
    bloom: &mut [u8],
    op: BatchOp,
) {
    match op {
        BatchOp::Put { key, value } => {
            memtable_set(memtable, memtable_bytes, bloom, MemKey::from_vec(key), Some(value));
        }
        BatchOp::Delete { key } => {
            memtable_set(memtable, memtable_bytes, bloom, MemKey::from_vec(key), None);
        }
        BatchOp::DeleteRange { .. } => {
            unreachable!("range deletes are materialized by the caller")
        }
    }
}

fn visible_range_keys<E: Environment>(
    tables: &[SstTable<E>],
    memtable: &BTreeMap<MemKey, Option<Vec<u8>>>,
    start: &[u8],
    end: &[u8],
) -> IoResult<Vec<Vec<u8>>> {
    if start >= end {
        return Ok(Vec::new());
    }
    let bounds = (
        Bound::Included(MemKey::from_slice(start)),
        Bound::Excluded(MemKey::from_slice(end)),
    );
    let mut merged: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
    for table in tables {
        for (key, value) in table.scan_range(start, end)? {
            merged.insert(key, value);
        }
    }
    for (key, value) in memtable.range(bounds) {
        merged.insert(key.to_vec(), value.clone());
    }
    Ok(merged
        .into_iter()
        .filter_map(|(key, value)| value.map(|_| key))
        .collect())
}

/// One sorted block-streaming cursor over an SST table's entries in `[start, end)`.
/// Blocks stay owned by the shared cache as immutable `Arc`s; no per-entry copies
/// are made while merging.
struct SstRangeCursor<'a, E: Environment> {
    table: &'a SstTable<E>,
    cache: &'a SstBlockCache,
    start: &'a [u8],
    end: &'a [u8],
    next_block: usize,
    block: Option<Arc<CachedBlock>>,
    pos: usize,
}

impl<'a, E: Environment> SstRangeCursor<'a, E> {
    fn new(
        table: &'a SstTable<E>,
        cache: &'a SstBlockCache,
        start: &'a [u8],
        end: &'a [u8],
    ) -> Self {
        let next_block = table
            .blocks
            .partition_point(|meta| meta.last_key.as_slice() < start);
        Self {
            table,
            cache,
            start,
            end,
            next_block,
            block: None,
            pos: 0,
        }
    }

    fn refill(&mut self) -> IoResult<bool> {
        self.block = None;
        self.pos = 0;
        let block_count = self.table.blocks.len();
        while self.next_block < block_count {
            let idx = self.next_block;
            let meta = &self.table.blocks[idx];
            if meta.first_key.as_slice() >= self.end {
                self.next_block = block_count;
                return Ok(false);
            }
            self.next_block += 1;
            let block = self.cache.get_block(self.table, idx)?;
            let first = block
                .entries
                .partition_point(|entry| block.key(entry) < self.start);
            if first < block.entries.len() && block.key(&block.entries[first]) < self.end {
                self.block = Some(block);
                self.pos = first;
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn is_active(&self) -> bool {
        self.block.is_some()
    }

    fn current_key(&self) -> &[u8] {
        let block = self.block.as_ref().expect("active cursor block");
        block.key(&block.entries[self.pos])
    }

    fn current_value(&self) -> Option<&[u8]> {
        let block = self.block.as_ref().expect("active cursor block");
        block.value(&block.entries[self.pos])
    }

    fn advance(&mut self) -> IoResult<bool> {
        self.pos += 1;
        let has_next = self.block.as_ref().is_some_and(|block| {
            self.pos < block.entries.len() && block.key(&block.entries[self.pos]) < self.end
        });
        if has_next {
            Ok(true)
        } else {
            self.refill()
        }
    }
}

impl<E: Environment> LsmStore<E> {
    pub fn open(env: &mut E, prefix: &str) -> IoResult<Self> {
        Self::open_with_config(env, prefix, LsmConfig::default())
    }

    pub fn open_with_compaction_threshold(
        env: &mut E,
        prefix: &str,
        compaction_threshold: usize,
    ) -> IoResult<Self> {
        assert!(
            compaction_threshold >= 1,
            "LSM compaction threshold must be >= 1"
        );
        let config = LsmConfig {
            compaction: CompactionStrategy::SizeTiered {
                max_tables: compaction_threshold,
            },
            ..LsmConfig::default()
        };
        Self::open_with_config(env, prefix, config)
    }

    pub fn open_with_config(env: &mut E, prefix: &str, config: LsmConfig) -> IoResult<Self> {
        crate::validate_storage_prefix(prefix)?;
        config.validate()?;
        let tmp_prefix = format!("{prefix}.");
        for path in env.list_files() {
            if path.starts_with(&tmp_prefix) && path.ends_with(".tmp") {
                let _ = env.remove_file(&path);
            }
        }

        let m_path = manifest_path(prefix);
        let manifest = if env.file_exists(&m_path) {
            read_manifest(env, &m_path)?
        } else {
            Manifest {
                wal_generation: 1,
                checkpoint_lsn: 0,
                active_ssts: Vec::new(),
                next_sst_id: 1,
            }
        };
        let backup_manifest = if config.manifest_backup
            && env.file_exists(&manifest_backup_path(prefix))
        {
            read_manifest(env, &manifest_backup_path(prefix)).ok()
        } else {
            None
        };

        let mut tables = Vec::with_capacity(manifest.active_ssts.len());
        for id in &manifest.active_ssts {
            let table = SstTable::load(env, *id, sst_path(prefix, *id))?;
            if config.verify_blocks_on_open {
                table.verify_all()?;
            }
            tables.push(table);
        }

        let mut active_paths: std::collections::BTreeSet<String> =
            tables.iter().map(|t| t.path.clone()).collect();
        let mut protected_wal_gens = std::collections::BTreeSet::new();
        protected_wal_gens.insert(manifest.wal_generation);
        if let Some(backup) = &backup_manifest {
            for id in &backup.active_ssts {
                active_paths.insert(sst_path(prefix, *id));
            }
            protected_wal_gens.insert(backup.wal_generation);
        }
        let sst_prefix = format!("{prefix}.sst.");
        for path in env.list_files() {
            if path.starts_with(&sst_prefix) && !active_paths.contains(&path) {
                let _ = env.remove_file(&path);
            }
        }
        if config.manifest_backup {
            let wal_prefix = format!("{prefix}.wal.");
            for path in env.list_files() {
                if let Some(suffix) = path.strip_prefix(&wal_prefix) {
                    let keep = suffix
                        .parse::<u64>()
                        .is_ok_and(|gen| protected_wal_gens.contains(&gen));
                    if !keep {
                        let _ = env.remove_file(&path);
                    }
                }
            }
        }

        let w_path = wal_segment_path(prefix, manifest.wal_generation);
        let start_lsn = manifest
            .checkpoint_lsn
            .checked_add(1)
            .ok_or_else(|| IoError::InvalidInput("LSM checkpoint_lsn overflow".to_string()))?;
        let (wal, records, _stats) = Wal::open_from(env, &w_path, start_lsn)?;
        let mut memtable = BTreeMap::new();
        let mut memtable_bloom = vec![0u8; MEMTABLE_BLOOM_BYTES];
        let mut replay_bytes = 0usize;
        for rec in records {
            for op in decode_wal_payload(&rec.payload)? {
                match op {
                    BatchOp::DeleteRange { start, end } => {
                        let keys = visible_range_keys(&tables, &memtable, &start, &end)?;
                        for key in keys {
                            memtable_set(
                                &mut memtable,
                                &mut replay_bytes,
                                &mut memtable_bloom,
                                MemKey::from_vec(key),
                                None,
                            );
                        }
                    }
                    other => apply_op(&mut memtable, &mut replay_bytes, &mut memtable_bloom, other),
                }
            }
        }

        Ok(Self {
            prefix: prefix.to_string(),
            checkpoint_lsn: manifest.checkpoint_lsn,
            wal_generation: manifest.wal_generation,
            next_sst_id: manifest.next_sst_id,
            config,
            unsynced_frames: 0,
            auto_flush_threshold_bytes: None,
            memtable_bytes: memtable.iter().map(|(k, v)| entry_bytes(k.as_slice(), v)).sum(),
            memtable,
            memtable_bloom,
            tables,
            block_cache: SstBlockCache::new(config.cache_blocks, config.cache_bytes),
            wal: Some(wal),
            txns: BTreeMap::new(),
            active_session: 0,
            commit_version: 0,
            commit_history: Vec::new(),
            mutation_epoch: 0,
            wal_capture: None,
        })
    }

    /// Selects the session whose transaction overlay is used by the `StorageEngine` methods.
    /// Returns the previously selected session id.
    pub fn set_active_session(&mut self, session: u64) -> u64 {
        let previous = self.active_session;
        self.active_session = session;
        previous
    }

    pub fn active_session(&self) -> u64 {
        self.active_session
    }

    pub fn mutation_epoch(&self) -> u64 {
        self.mutation_epoch
    }

    fn mark_mutated(&mut self) {
        self.mutation_epoch = self.mutation_epoch.wrapping_add(1);
    }

    fn base_get_current(&self, key: &[u8]) -> IoResult<Option<Vec<u8>>> {
        if memtable_bloom_may_contain(&self.memtable_bloom, key) {
            if let Some(value) = memtable_get(&self.memtable, key) {
                return Ok(value.clone());
            }
        }
        for table in self.tables.iter().rev() {
            if let Some(entry) = table.get_entry_cached(key, &self.block_cache)? {
                return Ok(entry);
            }
        }
        Ok(None)
    }

    /// Reads a committed value ignoring any active transaction overlay.
    pub fn get_committed(&self, key: &[u8]) -> IoResult<Option<Vec<u8>>> {
        self.base_get_current(key)
    }

    /// Visits the visible value for `key` (honoring the active transaction overlay
    /// and snapshot isolation) without cloning it out of the memtable.
    pub fn get_with<T, ErrT, F>(&self, key: &[u8], f: F) -> Result<Option<T>, ErrT>
    where
        ErrT: From<IoError>,
        F: FnOnce(&[u8]) -> Result<T, ErrT>,
    {
        if let Some(txn) = self.txns.get(&self.active_session) {
            if let Some(entry) = txn.overlay.get(key) {
                return match &entry.value {
                    Some(value) => f(value).map(Some),
                    None => Ok(None),
                };
            }
            if let Some(snapshot_version) = txn.snapshot_version {
                return match self
                    .base_get_at_snapshot(key, snapshot_version)
                    .map_err(ErrT::from)?
                {
                    Some(value) => f(&value).map(Some),
                    None => Ok(None),
                };
            }
        }
        if memtable_bloom_may_contain(&self.memtable_bloom, key) {
            if let Some(value) = memtable_get(&self.memtable, key) {
                return match value {
                    Some(value) => f(value).map(Some),
                    None => Ok(None),
                };
            }
        }
        for table in self.tables.iter().rev() {
            if let Some(entry) = table
                .get_entry_cached(key, &self.block_cache)
                .map_err(ErrT::from)?
            {
                return match entry {
                    Some(value) => f(&value).map(Some),
                    None => Ok(None),
                };
            }
        }
        Ok(None)
    }

    /// Scans committed live key/value pairs ignoring any active transaction overlay.
    pub fn scan_committed(&self, start: &[u8], end: &[u8]) -> IoResult<Vec<(Vec<u8>, Vec<u8>)>> {
        self.base_scan_current_live(start, end)
    }

    /// Visits visible live key/value pairs in `[start, end)` in key order without
    /// cloning memtable entries when no SST overlaps the range.
    pub fn scan_visit<ErrT, F>(
        &self,
        start: &[u8],
        end: &[u8],
        mut visit: F,
    ) -> Result<(), ErrT>
    where
        ErrT: From<IoError>,
        F: FnMut(&[u8], &[u8]) -> Result<(), ErrT>,
    {
        if start >= end {
            return Ok(());
        }
        if !self.txns.contains_key(&self.active_session) {
            if !self.tables.iter().any(|table| table.overlaps(start, end)) {
                for (key, value) in self
                    .memtable
                        .range((
                            Bound::Included(MemKey::from_slice(start)),
                            Bound::Excluded(MemKey::from_slice(end)),
                        ))
                {
                    if let Some(value) = value {
                        visit(key.as_slice(), value)?;
                    }
                }
                return Ok(());
            }
            let mut cursors: Vec<SstRangeCursor<'_, E>> = Vec::new();
            for table in &self.tables {
                if !table.overlaps(start, end) {
                    continue;
                }
                let mut cursor = SstRangeCursor::new(table, &self.block_cache, start, end);
                if cursor.refill().map_err(ErrT::from)? {
                    cursors.push(cursor);
                }
            }
            let mut mem_iter = self
                .memtable
                .range((
                    Bound::Included(MemKey::from_slice(start)),
                    Bound::Excluded(MemKey::from_slice(end)),
                ))
                .peekable();
            if cursors.len() == 1 && mem_iter.peek().is_none() {
                let cursor = &mut cursors[0];
                while cursor.is_active() {
                    if let Some(value) = cursor.current_value() {
                        visit(cursor.current_key(), value)?;
                    }
                    if !cursor.advance().map_err(ErrT::from)? {
                        break;
                    }
                }
                return Ok(());
            }
            let mut key_buf = Vec::with_capacity(32);
            loop {
                let has_mem = mem_iter.peek().is_some();
                let mut found = false;
                let mut min_is_mem = false;
                let mut min_idx = 0usize;
                for (idx, cursor) in cursors.iter().enumerate() {
                    if !cursor.is_active() {
                        continue;
                    }
                    let key = cursor.current_key();
                    if !found {
                        found = true;
                        min_idx = idx;
                    } else {
                        let current = if min_is_mem {
                            mem_iter.peek().unwrap().0.as_slice()
                        } else {
                            cursors[min_idx].current_key()
                        };
                        if key < current {
                            min_idx = idx;
                            min_is_mem = false;
                        }
                    }
                }
                if has_mem {
                    let key = mem_iter.peek().unwrap().0.as_slice();
                    if !found {
                        found = true;
                        min_is_mem = true;
                    } else {
                        let current = if min_is_mem {
                            key
                        } else {
                            cursors[min_idx].current_key()
                        };
                        if key < current {
                            min_is_mem = true;
                        }
                    }
                }
                if !found {
                    break;
                }
                key_buf.clear();
                if min_is_mem {
                    key_buf.extend_from_slice(mem_iter.peek().unwrap().0.as_slice());
                } else {
                    key_buf.extend_from_slice(cursors[min_idx].current_key());
                }
                // Newer sources win: memtable, then SST tables newest to oldest.
                let mut visited = None;
                if has_mem && mem_iter.peek().unwrap().0.as_slice() == key_buf.as_slice() {
                    visited = Some(mem_iter.peek().unwrap().1.as_deref());
                } else {
                    for cursor in cursors.iter().rev() {
                        if cursor.is_active() && cursor.current_key() == key_buf.as_slice() {
                            visited = Some(cursor.current_value());
                            break;
                        }
                    }
                }
                if let Some(Some(value)) = visited {
                    visit(key_buf.as_slice(), value)?;
                }
                for cursor in cursors.iter_mut() {
                    if cursor.is_active() && cursor.current_key() == key_buf.as_slice() {
                        cursor.advance().map_err(ErrT::from)?;
                    }
                }
                if let Some((key, _)) = mem_iter.peek() {
                    if key.as_slice() == key_buf.as_slice() {
                        mem_iter.next();
                    }
                }
            }
            return Ok(());
        }
        let pairs = <Self as StorageEngine>::scan(self, start, end).map_err(ErrT::from)?;
        for (key, value) in &pairs {
            visit(key, value)?;
        }
        Ok(())
    }

    fn memtable_scan_live(&self, start: &[u8], end: &[u8]) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut out = Vec::new();
        for (key, value) in self
            .memtable
                .range((
                    Bound::Included(MemKey::from_slice(start)),
                    Bound::Excluded(MemKey::from_slice(end)),
                ))
        {
            if let Some(value) = value {
                out.push((key.to_vec(), value.clone()));
            }
        }
        out
    }

    fn base_scan_current_live(
        &self,
        start: &[u8],
        end: &[u8],
    ) -> IoResult<Vec<(Vec<u8>, Vec<u8>)>> {
        if start >= end {
            return Ok(Vec::new());
        }
        if !self.tables.iter().any(|table| table.overlaps(start, end)) {
            return Ok(self.memtable_scan_live(start, end));
        }
        let mut merged: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
        for table in &self.tables {
            if !table.overlaps(start, end) {
                continue;
            }
            for (key, value) in table.scan_range_cached(start, end, &self.block_cache)? {
                merged.insert(key, value);
            }
        }
        for (key, value) in self
            .memtable
                .range((
                    Bound::Included(MemKey::from_slice(start)),
                    Bound::Excluded(MemKey::from_slice(end)),
                ))
        {
            merged.insert(key.to_vec(), value.clone());
        }
        let mut out = Vec::with_capacity(merged.len());
        for (key, value) in merged {
            if let Some(value) = value {
                out.push((key, value));
            }
        }
        Ok(out)
    }

    fn base_scan_current(
        &self,
        start: &[u8],
        end: &[u8],
    ) -> IoResult<BTreeMap<Vec<u8>, Option<Vec<u8>>>> {
        let mut merged: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
        for table in &self.tables {
            if !table.overlaps(start, end) {
                continue;
            }
            for (key, value) in table.scan_range_cached(start, end, &self.block_cache)? {
                merged.insert(key, value);
            }
        }
        for (key, value) in self
            .memtable
                .range((
                    Bound::Included(MemKey::from_slice(start)),
                    Bound::Excluded(MemKey::from_slice(end)),
                ))
        {
            merged.insert(key.to_vec(), value.clone());
        }
        Ok(merged)
    }

    fn base_get_at_snapshot(
        &self,
        key: &[u8],
        snapshot_version: u64,
    ) -> IoResult<Option<Vec<u8>>> {
        let mut value = self.base_get_current(key)?;
        for record in self.commit_history.iter().rev() {
            if record.version <= snapshot_version {
                break;
            }
            if let Some(old) = record.changes.get(key) {
                value = old.clone();
            }
        }
        Ok(value)
    }

    fn base_scan_at_snapshot(
        &self,
        start: &[u8],
        end: &[u8],
        snapshot_version: u64,
    ) -> IoResult<BTreeMap<Vec<u8>, Option<Vec<u8>>>> {
        let mut merged = self.base_scan_current(start, end)?;
        for record in self.commit_history.iter().rev() {
            if record.version <= snapshot_version {
                break;
            }
            for (key, old) in record
                .changes
                .range::<[u8], _>((Bound::Included(start), Bound::Excluded(end)))
            {
                merged.insert(key.clone(), old.clone());
            }
        }
        Ok(merged)
    }

    /// Commit history is only observable to snapshot-isolation transactions.
    fn tracks_commit_history(&self) -> bool {
        self.txns
            .values()
            .any(|txn| txn.snapshot_version.is_some())
    }

    fn prune_commit_history(&mut self) {
        let oldest_snapshot = self
            .txns
            .values()
            .filter_map(|txn| txn.snapshot_version)
            .min();
        match oldest_snapshot {
            Some(version) => {
                self.commit_history.retain(|record| record.version > version);
            }
            None => self.commit_history.clear(),
        }
    }

    fn record_commit(
        &mut self,
        changes: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
        next_version: u64,
    ) {
        self.commit_version = next_version;
        self.commit_history.push(CommitRecord {
            version: next_version,
            changes,
        });
        self.prune_commit_history();
    }

    fn next_commit_version(&self) -> IoResult<u64> {
        self.commit_version
            .checked_add(1)
            .ok_or_else(|| IoError::InvalidInput("commit version overflow".to_string()))
    }

    fn capture_old_values(&self, batch: &WriteBatch) -> IoResult<BTreeMap<Vec<u8>, Option<Vec<u8>>>> {
        let mut old = BTreeMap::new();
        for op in batch.ops() {
            match op {
                BatchOp::Put { key, .. } | BatchOp::Delete { key } => {
                    if !old.contains_key(key) {
                        old.insert(key.clone(), self.base_get_current(key)?);
                    }
                }
                BatchOp::DeleteRange { start, end } => {
                    for (key, value) in self.base_scan_current(start, end)? {
                        if value.is_some() && !old.contains_key(&key) {
                            old.insert(key, value);
                        }
                    }
                }
            }
        }
        Ok(old)
    }

    fn stage_txn_put_slice(
        &mut self,
        session: u64,
        key: &[u8],
        value: Option<&[u8]>,
    ) -> IoResult<()> {
        let txn = self
            .txns
            .get_mut(&session)
            .ok_or_else(|| IoError::InvalidInput("transaction not active".to_string()))?;
        if let Some(entry) = txn.overlay.get_mut(key) {
            Self::stage_txn_value_into(entry, value);
        } else {
            txn.overlay.insert(
                MemKey::from_slice(key),
                TxnEntry {
                    value: value.map(|v| v.to_vec()),
                    first_base: None,
                    base_deferred: true,
                },
            );
        }
        txn.started = true;
        self.mark_mutated();
        Ok(())
    }

    fn stage_txn_put_owned(
        &mut self,
        session: u64,
        key: Vec<u8>,
        value: Option<Vec<u8>>,
    ) -> IoResult<()> {
        let txn = self
            .txns
            .get_mut(&session)
            .ok_or_else(|| IoError::InvalidInput("transaction not active".to_string()))?;
        match txn.overlay.entry(MemKey::from_vec(key)) {
            std::collections::btree_map::Entry::Occupied(mut entry) => {
                entry.get_mut().value = value;
            }
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(TxnEntry {
                    value,
                    first_base: None,
                    base_deferred: true,
                });
            }
        }
        txn.started = true;
        self.mark_mutated();
        Ok(())
    }

    fn stage_txn_op(&mut self, session: u64, op: BatchOp) -> IoResult<()> {
        match op {
            BatchOp::Put { key, value } => self.stage_txn_put_owned(session, key, Some(value)),
            BatchOp::Delete { key } => self.stage_txn_put_owned(session, key, None),
            BatchOp::DeleteRange { .. } => Err(IoError::InvalidInput(
                "range delete must be expanded before staging".to_string(),
            )),
        }
    }

    /// Runs a closure with batched access to a transaction's overlay, avoiding
    /// repeated session lookups when staging several related writes.
    pub fn with_transaction_stage<R>(
        &mut self,
        session: u64,
        f: impl FnOnce(&mut TransactionStage<'_>) -> R,
    ) -> IoResult<R> {
        let out = {
            let txn = self
                .txns
                .get_mut(&session)
                .ok_or_else(|| IoError::InvalidInput("transaction not active".to_string()))?;
            let mut stage = TransactionStage { txn };
            let out = f(&mut stage);
            stage.txn.started = true;
            out
        };
        self.mark_mutated();
        Ok(out)
    }

    fn stage_txn_value_into(entry: &mut TxnEntry, value: Option<&[u8]>) {
        match (value, entry.value.as_mut()) {
            (Some(value), Some(old)) => {
                old.clear();
                old.extend_from_slice(value);
            }
            (Some(value), None) => entry.value = Some(value.to_vec()),
            (None, _) => entry.value = None,
        }
    }

    fn stage_txn_put_into(
        txn: &mut StoreTxn,
        key: &[u8],
        value: Option<&[u8]>,
    ) {
        if let Some(entry) = txn.overlay.get_mut(key) {
            Self::stage_txn_value_into(entry, value);
        } else {
            txn.overlay.insert(
                MemKey::from_slice(key),
                TxnEntry {
                    value: value.map(|v| v.to_vec()),
                    first_base: None,
                    base_deferred: true,
                },
            );
        }
        txn.started = true;
    }

    fn stage_txn_payload(&mut self, session: u64, payload: &[u8]) -> IoResult<()> {
        let count = validate_encoded_batch(payload)?;
        if count == 0 {
            return Ok(());
        }
        let Some(mut txn) = self.txns.remove(&session) else {
            return Err(IoError::InvalidInput("transaction not active".to_string()));
        };
        let result = (|| -> IoResult<()> {
            let mut pos = 5usize;
            for _ in 0..count {
                match payload[pos] {
                    OP_PUT => {
                        let key_len = u32::from_le_bytes(
                            payload[pos + 1..pos + 5].try_into().unwrap(),
                        ) as usize;
                        let val_len = u32::from_le_bytes(
                            payload[pos + 5..pos + 9].try_into().unwrap(),
                        ) as usize;
                        let key_start = pos + 9;
                        let val_start = key_start + key_len;
                        let key = &payload[key_start..val_start];
                        let value = &payload[val_start..val_start + val_len];
                        Self::stage_txn_put_into(&mut txn, key, Some(value));
                        pos = val_start + val_len;
                    }
                    OP_DELETE => {
                        let key_len = u32::from_le_bytes(
                            payload[pos + 1..pos + 5].try_into().unwrap(),
                        ) as usize;
                        let key = &payload[pos + 5..pos + 5 + key_len];
                        Self::stage_txn_put_into(&mut txn, key, None);
                        pos += 5 + key_len;
                    }
                    OP_DELETE_RANGE => {
                        let start_len = u32::from_le_bytes(
                            payload[pos + 1..pos + 5].try_into().unwrap(),
                        ) as usize;
                        let end_len = u32::from_le_bytes(
                            payload[pos + 5..pos + 9].try_into().unwrap(),
                        ) as usize;
                        let start = &payload[pos + 9..pos + 9 + start_len];
                        let end =
                            &payload[pos + 9 + start_len..pos + 9 + start_len + end_len];
                        let keys =
                            self.txn_visible_range_keys_with(&txn, start, end)?;
                        for key in keys {
                            Self::stage_txn_put_into(&mut txn, &key, None);
                        }
                        pos += 9 + start_len + end_len;
                    }
                    other => {
                        return Err(IoError::InvalidInput(format!(
                            "unknown WAL mutation tag: {other:#x}"
                        )))
                    }
                }
            }
            Ok(())
        })();
        self.txns.insert(session, txn);
        self.mark_mutated();
        result
    }

    fn resolve_deferred_bases(&mut self) -> IoResult<()> {
        if self.txns.is_empty() {
            return Ok(());
        }
        let sessions: Vec<u64> = self.txns.keys().copied().collect();
        for session in sessions {
            let Some(mut txn) = self.txns.remove(&session) else {
                continue;
            };
            let result = (|| -> IoResult<()> {
                for (key, entry) in txn.overlay.iter_mut() {
                    if entry.base_deferred {
                        entry.first_base = self.base_get_current(key.as_slice())?;
                        entry.base_deferred = false;
                    }
                }
                for (_, snapshot) in txn.savepoints.iter_mut() {
                    for (key, entry) in snapshot.iter_mut() {
                        if entry.base_deferred {
                            entry.first_base = self.base_get_current(key.as_slice())?;
                            entry.base_deferred = false;
                        }
                    }
                }
                Ok(())
            })();
            self.txns.insert(session, txn);
            result?;
        }
        Ok(())
    }

    fn txn_visible_range_keys(
        &self,
        session: u64,
        start: &[u8],
        end: &[u8],
    ) -> IoResult<Vec<Vec<u8>>> {
        if start >= end {
            return Ok(Vec::new());
        }
        let txn = self
            .txns
            .get(&session)
            .ok_or_else(|| IoError::InvalidInput("transaction not active".to_string()))?;
        self.txn_visible_range_keys_with(txn, start, end)
    }

    fn txn_visible_range_keys_with(
        &self,
        txn: &StoreTxn,
        start: &[u8],
        end: &[u8],
    ) -> IoResult<Vec<Vec<u8>>> {
        let mut visible = match txn.snapshot_version {
            Some(version) => self.base_scan_at_snapshot(start, end, version)?,
            None => self.base_scan_current(start, end)?,
        };
        for (key, entry) in txn.overlay.range::<[u8], _>((
            Bound::Included(start),
            Bound::Excluded(end),
        )) {
            visible.insert(key.to_vec(), entry.value.clone());
        }
        Ok(visible
            .into_iter()
            .filter_map(|(key, value)| value.map(|_| key))
            .collect())
    }

    fn stage_txn_batch(&mut self, session: u64, batch: &WriteBatch) -> IoResult<()> {
        if !self.txns.contains_key(&session) {
            return Err(IoError::InvalidInput("transaction not active".to_string()));
        }
        for op in batch.ops() {
            match op {
                BatchOp::DeleteRange { start, end } => {
                    let keys = self.txn_visible_range_keys(session, start, end)?;
                    for key in keys {
                        self.stage_txn_put_owned(session, key, None)?;
                    }
                }
                BatchOp::Put { key, value } => {
                    self.stage_txn_put_slice(session, key, Some(value))?;
                }
                BatchOp::Delete { key } => {
                    self.stage_txn_put_slice(session, key, None)?;
                }
            }
        }
        if let Some(txn) = self.txns.get_mut(&session) {
            txn.started = true;
        }
        Ok(())
    }

    fn stage_txn_batch_owned(&mut self, session: u64, batch: WriteBatch) -> IoResult<()> {
        if !self.txns.contains_key(&session) {
            return Err(IoError::InvalidInput("transaction not active".to_string()));
        }
        for op in batch.into_ops() {
            match op {
                BatchOp::DeleteRange { start, end } => {
                    let keys = self.txn_visible_range_keys(session, &start, &end)?;
                    for key in keys {
                        self.stage_txn_put_owned(session, key, None)?;
                    }
                }
                BatchOp::Put { key, value } => {
                    self.stage_txn_put_owned(session, key, Some(value))?;
                }
                BatchOp::Delete { key } => {
                    self.stage_txn_put_owned(session, key, None)?;
                }
            }
        }
        if let Some(txn) = self.txns.get_mut(&session) {
            txn.started = true;
        }
        Ok(())
    }

    fn apply_committed_batch(&mut self, batch: &WriteBatch) -> IoResult<()> {
        if batch.is_empty() {
            return Ok(());
        }
        if !self.txns.is_empty() {
            self.resolve_deferred_bases()?;
        }
        let track_history = self.tracks_commit_history();
        let old_values = if track_history {
            Some(self.capture_old_values(batch)?)
        } else {
            None
        };
        let next_version = self.next_commit_version()?;
        self.append_wal_with(batch_payload_len(batch), |buf| encode_batch_into(buf, batch))?;
        for op in batch.ops() {
            match op {
                BatchOp::Put { key, value } => {
                    memtable_set(
                        &mut self.memtable,
                        &mut self.memtable_bytes,
                        &mut self.memtable_bloom,
                        MemKey::from_slice(key),
                        Some(value.clone()),
                    );
                }
                BatchOp::Delete { key } => {
                    memtable_set(
                        &mut self.memtable,
                        &mut self.memtable_bytes,
                        &mut self.memtable_bloom,
                        MemKey::from_slice(key),
                        None,
                    );
                }
                BatchOp::DeleteRange { start, end } => {
                    let keys = visible_range_keys(&self.tables, &self.memtable, start, end)?;
                    for key in keys {
                        memtable_set(
                            &mut self.memtable,
                            &mut self.memtable_bytes,
                            &mut self.memtable_bloom,
                            MemKey::from_vec(key),
                            None,
                        );
                    }
                }
            }
        }
        if let Some(old_values) = old_values {
            self.record_commit(old_values, next_version);
        } else {
            self.commit_version = next_version;
        }
        Ok(())
    }

    fn apply_committed_batch_owned(&mut self, batch: WriteBatch) -> IoResult<()> {
        if batch.is_empty() {
            return Ok(());
        }
        if !self.txns.is_empty() {
            self.resolve_deferred_bases()?;
        }
        let track_history = self.tracks_commit_history();
        let old_values = if track_history {
            Some(self.capture_old_values(&batch)?)
        } else {
            None
        };
        let next_version = self.next_commit_version()?;
        self.append_wal_with(batch_payload_len(&batch), |buf| {
            encode_batch_into(buf, &batch)
        })?;
        for op in batch.into_ops() {
            match op {
                BatchOp::Put { key, value } => {
                    memtable_set(
                        &mut self.memtable,
                        &mut self.memtable_bytes,
                        &mut self.memtable_bloom,
                        MemKey::from_vec(key),
                        Some(value),
                    );
                }
                BatchOp::Delete { key } => {
                    memtable_set(
                        &mut self.memtable,
                        &mut self.memtable_bytes,
                        &mut self.memtable_bloom,
                        MemKey::from_vec(key),
                        None,
                    );
                }
                BatchOp::DeleteRange { start, end } => {
                    let keys = visible_range_keys(&self.tables, &self.memtable, &start, &end)?;
                    for key in keys {
                        memtable_set(
                        &mut self.memtable,
                        &mut self.memtable_bytes,
                        &mut self.memtable_bloom,
                        MemKey::from_vec(key),
                        None,
                    );
                    }
                }
            }
        }
        if let Some(old_values) = old_values {
            self.record_commit(old_values, next_version);
        } else {
            self.commit_version = next_version;
        }
        Ok(())
    }

    /// Applies an atomic batch, consuming it to move keys and values into the
    /// memtable without cloning. Preserves WAL, MVCC history, and transaction
    /// staging semantics of `StorageEngine::apply_batch`.
    pub fn apply_batch_owned(&mut self, batch: WriteBatch) -> IoResult<()> {
        if batch.is_empty() {
            return Ok(());
        }
        let session = self.active_session;
        if self.txns.contains_key(&session) {
            return self.stage_txn_batch_owned(session, batch);
        }
        self.apply_committed_batch_owned(batch)
    }

    /// Applies a pre-encoded `OP_BATCH` payload atomically. Preserves the same WAL
    /// frame bytes, memtable results, transaction staging, and MVCC history semantics
    /// as `apply_batch_owned` while skipping per-key `Vec` allocation.
    pub fn apply_encoded_batch_owned(&mut self, payload: Vec<u8>) -> IoResult<()> {
        let session = self.active_session;
        if self.txns.contains_key(&session) {
            return self.stage_txn_payload(session, &payload);
        }
        let count = validate_encoded_batch(&payload)?;
        if count == 0 {
            return Ok(());
        }
        if !self.txns.is_empty() {
            let ops = decode_wal_payload(&payload)?;
            return self.apply_committed_batch_owned(WriteBatch::from_ops(ops));
        }
        let next_version = self.next_commit_version()?;
        self.append_wal_with(payload.len(), |buf| {
            buf.extend_from_slice(&payload);
            Ok(())
        })?;
        let mut pos = 5usize;
        for _ in 0..count {
            match payload[pos] {
                OP_PUT => {
                    let key_len =
                        u32::from_le_bytes(payload[pos + 1..pos + 5].try_into().unwrap()) as usize;
                    let val_len = u32::from_le_bytes(
                        payload[pos + 5..pos + 9].try_into().unwrap(),
                    ) as usize;
                    let key_start = pos + 9;
                    let val_start = key_start + key_len;
                    let key = &payload[key_start..val_start];
                    let value = &payload[val_start..val_start + val_len];
                    memtable_set(
                        &mut self.memtable,
                        &mut self.memtable_bytes,
                        &mut self.memtable_bloom,
                        MemKey::from_slice(key),
                        Some(value.to_vec()),
                    );
                    pos = val_start + val_len;
                }
                OP_DELETE => {
                    let key_len =
                        u32::from_le_bytes(payload[pos + 1..pos + 5].try_into().unwrap()) as usize;
                    let key = &payload[pos + 5..pos + 5 + key_len];
                    memtable_set(
                        &mut self.memtable,
                        &mut self.memtable_bytes,
                        &mut self.memtable_bloom,
                        MemKey::from_slice(key),
                        None,
                    );
                    pos += 5 + key_len;
                }
                OP_DELETE_RANGE => {
                    let start_len =
                        u32::from_le_bytes(payload[pos + 1..pos + 5].try_into().unwrap()) as usize;
                    let end_len =
                        u32::from_le_bytes(payload[pos + 5..pos + 9].try_into().unwrap()) as usize;
                    let start = &payload[pos + 9..pos + 9 + start_len];
                    let end = &payload[pos + 9 + start_len..pos + 9 + start_len + end_len];
                    let keys = visible_range_keys(&self.tables, &self.memtable, start, end)?;
                    for key in keys {
                        memtable_set(
                            &mut self.memtable,
                            &mut self.memtable_bytes,
                            &mut self.memtable_bloom,
                            MemKey::from_vec(key),
                            None,
                        );
                    }
                    pos += 9 + start_len + end_len;
                }
                other => {
                    return Err(IoError::InvalidInput(format!(
                        "unknown WAL mutation tag: {other:#x}"
                    )))
                }
            }
        }
        self.commit_version = next_version;
        Ok(())
    }

    /// Starts buffering writes in memory until commit or rollback for `session`.
    pub fn begin_transaction_for(
        &mut self,
        session: u64,
        isolation: IsolationLevel,
    ) -> IoResult<()> {
        if !self.txns.contains_key(&session) {
            let snapshot_version = match isolation {
                IsolationLevel::ReadCommitted => None,
                IsolationLevel::RepeatableRead | IsolationLevel::Serializable => {
                    Some(self.commit_version)
                }
            };
            self.txns.insert(
                session,
                StoreTxn::new(isolation, snapshot_version),
            );
        }
        Ok(())
    }

    /// Starts buffering writes in memory until commit or rollback.
    pub fn begin_transaction(&mut self) -> IoResult<()> {
        let session = self.active_session;
        self.begin_transaction_for(session, IsolationLevel::ReadCommitted)
    }

    pub fn transaction_active_for(&self, session: u64) -> bool {
        self.txns.contains_key(&session)
    }

    pub fn any_transaction_active(&self) -> bool {
        !self.txns.is_empty()
    }

    pub fn transaction_active(&self) -> bool {
        self.txns.contains_key(&self.active_session)
    }

    pub fn transaction_aborted_for(&self, session: u64) -> bool {
        self.txns.get(&session).is_some_and(|txn| txn.aborted)
    }

    pub fn mark_transaction_error_for(&mut self, session: u64) {
        if let Some(txn) = self.txns.get_mut(&session) {
            txn.aborted = true;
        }
    }

    pub fn mark_transaction_started_for(&mut self, session: u64) {
        if let Some(txn) = self.txns.get_mut(&session) {
            txn.started = true;
        }
    }

    pub fn transaction_started_for(&self, session: u64) -> bool {
        self.txns.get(&session).is_some_and(|txn| txn.started)
    }

    pub fn transaction_isolation_for(&self, session: u64) -> IsolationLevel {
        self.txns
            .get(&session)
            .map_or(IsolationLevel::ReadCommitted, |txn| txn.isolation)
    }

    /// Updates the isolation level before the transaction has executed any work.
    pub fn set_transaction_isolation_for(
        &mut self,
        session: u64,
        isolation: IsolationLevel,
    ) -> bool {
        let Some(txn) = self.txns.get_mut(&session) else {
            return false;
        };
        if txn.started {
            return false;
        }
        txn.isolation = isolation;
        txn.snapshot_version = match isolation {
            IsolationLevel::ReadCommitted => None,
            IsolationLevel::RepeatableRead | IsolationLevel::Serializable => {
                Some(self.commit_version)
            }
        };
        true
    }

    pub fn transaction_status_for(&self, session: u64) -> u8 {
        match self.txns.get(&session) {
            Some(txn) if txn.aborted => b'E',
            Some(_) => b'T',
            None => b'I',
        }
    }

    /// Snapshot of the transaction's overlay (key -> Some(value) put or None delete).
    pub fn transaction_overlay_for(
        &self,
        session: u64,
    ) -> Option<BTreeMap<Vec<u8>, Option<Vec<u8>>>> {
        self.txns.get(&session).map(|txn| {
            txn.overlay
                .iter()
                .map(|(key, entry)| (key.to_vec(), entry.value.clone()))
                .collect()
        })
    }

    /// Moves the transaction's overlay out without cloning. Used by commit paths that
    /// transform or commit the overlay in place; restore with
    /// [`Self::restore_transaction_overlay_for`] if committing does not proceed.
    pub fn take_transaction_overlay_for(
        &mut self,
        session: u64,
    ) -> Option<BTreeMap<Vec<u8>, Option<Vec<u8>>>> {
        self.take_transaction_overlay_with_bases_for(session, |_| false)
            .ok()
            .flatten()
            .map(|(overlay, _)| overlay.into_map())
    }

    /// Like [`Self::take_transaction_overlay_for`], also retaining the pre-transaction
    /// base values for keys accepted by `keep_base` (used by schema commit rebasing).
    pub fn take_transaction_overlay_with_bases_for<F>(
        &mut self,
        session: u64,
        keep_base: F,
    ) -> IoResult<
        Option<(
            TransactionOverlay,
            BTreeMap<Vec<u8>, Option<Vec<u8>>>,
        )>,
    >
    where
        F: Fn(&[u8]) -> bool,
    {
        if !self.txns.contains_key(&session) {
            return Ok(None);
        }
        let deferred_keys: Vec<Vec<u8>> = self
            .txns
            .get(&session)
            .map(|txn| {
                txn.overlay
                    .iter()
                    .filter(|(key, entry)| entry.base_deferred && keep_base(key.as_slice()))
                    .map(|(key, _)| key.to_vec())
                    .collect()
            })
            .unwrap_or_default();
        let mut resolved = Vec::with_capacity(deferred_keys.len());
        for key in deferred_keys {
            let base = self.base_get_current(&key)?;
            resolved.push((key, base));
        }
        if let Some(txn) = self.txns.get_mut(&session) {
            for (key, base) in resolved {
                if let Some(entry) = txn.overlay.get_mut(key.as_slice()) {
                    entry.first_base = base;
                    entry.base_deferred = false;
                }
            }
        }
        let txn = self.txns.get_mut(&session).unwrap();
        let mut entries = std::mem::take(&mut txn.overlay);
        let mut bases = BTreeMap::new();
        for (key, entry) in entries.iter_mut() {
            if keep_base(key.as_slice()) {
                bases.insert(key.to_vec(), entry.first_base.take());
            }
        }
        txn.detached_bases = bases.clone();
        Ok(Some((TransactionOverlay { entries }, bases)))
    }

    /// Restores an overlay previously moved out by [`Self::take_transaction_overlay_for`].
    pub fn set_transaction_overlay_for(
        &mut self,
        session: u64,
        overlay: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    ) -> bool {
        self.restore_transaction_overlay_for(session, overlay, BTreeMap::new())
    }

    /// Restores an overlay and any retained first bases after a failed commit.
    pub fn restore_transaction_overlay_for<O: Into<TransactionOverlay>>(
        &mut self,
        session: u64,
        overlay: O,
        mut bases: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    ) -> bool {
        if !self.txns.contains_key(&session) {
            return false;
        }
        let overlay = overlay.into();
        let mut entries = BTreeMap::new();
        for (key, entry) in overlay.entries {
            let first_base = match bases.remove(key.as_slice()) {
                Some(base) => base,
                None => self.base_get_current(key.as_slice()).unwrap_or(None),
            };
            entries.insert(
                key,
                TxnEntry {
                    value: entry.value,
                    first_base,
                    base_deferred: false,
                },
            );
        }
        if let Some(txn) = self.txns.get_mut(&session) {
            txn.overlay = entries;
            txn.detached_bases.clear();
            self.mark_mutated();
            true
        } else {
            false
        }
    }

    pub fn transaction_snapshot_version_for(&self, session: u64) -> Option<u64> {
        self.txns.get(&session).and_then(|txn| txn.snapshot_version)
    }

    /// Returns true when `key` was changed by a commit after the transaction's snapshot.
    pub fn transaction_key_conflicts(&self, session: u64, key: &[u8]) -> bool {
        let Some(snapshot) = self.transaction_snapshot_version_for(session) else {
            return false;
        };
        for record in self.commit_history.iter().rev() {
            if record.version <= snapshot {
                break;
            }
            if record.changes.contains_key(key) {
                return true;
            }
        }
        false
    }

    /// Committed value of `key` immediately before the transaction first wrote it.
    pub fn transaction_first_base_for(
        &self,
        session: u64,
        key: &[u8],
    ) -> Option<Option<Vec<u8>>> {
        self.txns.get(&session).and_then(|txn| {
            txn.overlay
                .get(key)
                .map(|entry| {
                    if entry.base_deferred {
                        self.get_committed(key).ok().flatten()
                    } else {
                        entry.first_base.clone()
                    }
                })
                .or_else(|| txn.detached_bases.get(key).cloned())
        })
    }

    /// Returns a conflicting key when committing `keys` would violate the transaction's
    /// snapshot isolation guarantees.
    pub fn transaction_conflict_key_for(
        &self,
        session: u64,
        keys: &std::collections::BTreeSet<Vec<u8>>,
    ) -> Option<Vec<u8>> {
        let snapshot = self.txns.get(&session)?.snapshot_version?;
        for key in keys {
            for record in self.commit_history.iter().rev() {
                if record.version <= snapshot {
                    break;
                }
                if record.changes.contains_key(key) {
                    return Some(key.clone());
                }
            }
        }
        None
    }

    pub fn transaction_conflict_key(&self, session: u64) -> Option<Vec<u8>> {
        let txn = self.txns.get(&session)?;
        let keys: std::collections::BTreeSet<Vec<u8>> = txn
            .overlay
            .keys()
            .map(|key| key.to_vec())
            .collect();
        self.transaction_conflict_key_for(session, &keys)
    }

    /// Atomically applies all buffered writes as one WAL batch frame.
    pub fn commit_transaction(&mut self) -> IoResult<()> {
        let session = self.active_session;
        self.commit_transaction_for(session)
    }

    pub fn commit_transaction_for(&mut self, session: u64) -> IoResult<()> {
        let Some((overlay, _)) =
            self.take_transaction_overlay_with_bases_for(session, |_| false)?
        else {
            return Ok(());
        };
        if self.txns.get(&session).is_some_and(|txn| txn.aborted) {
            return self.commit_transaction_with_overlay(session, overlay);
        }
        if self.transaction_snapshot_version_for(session).is_some() {
            let conflict = overlay
                .keys()
                .any(|key| self.transaction_key_conflicts(session, key));
            if conflict {
                self.restore_transaction_overlay_for(session, overlay, BTreeMap::new());
                if let Some(txn) = self.txns.get_mut(&session) {
                    txn.aborted = true;
                }
                return Err(IoError::InvalidInput(
                    "serialization failure: concurrent write conflict".to_string(),
                ));
            }
        }
        self.commit_transaction_with_overlay(session, overlay)
    }

    fn restore_overlay_entries(
        &self,
        overlay: TransactionOverlay,
    ) -> BTreeMap<MemKey, TxnEntry> {
        let mut entries = BTreeMap::new();
        for (key, entry) in overlay.entries {
            let first_base = self.base_get_current(key.as_slice()).unwrap_or(None);
            entries.insert(
                key,
                TxnEntry {
                    value: entry.value,
                    first_base,
                    base_deferred: false,
                },
            );
        }
        entries
    }

    /// Commits a session transaction after replacing its overlay with `overlay` (used to
    /// rebase transaction-local history/CDC sequences onto commit-ordered sequences).
    pub fn commit_transaction_with_overlay<O: Into<TransactionOverlay>>(
        &mut self,
        session: u64,
        overlay: O,
    ) -> IoResult<()> {
        let overlay: TransactionOverlay = overlay.into();
        let Some(mut txn) = self.txns.remove(&session) else {
            return Ok(());
        };
        self.mark_mutated();
        if txn.aborted || overlay.is_empty() {
            self.prune_commit_history();
            return Ok(());
        }
        if !self.txns.is_empty() {
            if let Err(err) = self.resolve_deferred_bases() {
                txn.overlay = self.restore_overlay_entries(overlay);
                self.txns.insert(session, txn);
                return Err(err);
            }
        }
        let track_history = self.tracks_commit_history();
        let old_values = if track_history {
            let mut old = BTreeMap::new();
            let mut failed = None;
            for key in overlay.keys() {
                match self.base_get_current(key) {
                    Ok(value) => {
                        old.insert(key.to_vec(), value);
                    }
                    Err(err) => {
                        failed = Some(err);
                        break;
                    }
                }
            }
            if let Some(err) = failed {
                txn.overlay = self.restore_overlay_entries(overlay);
                self.txns.insert(session, txn);
                return Err(err);
            }
            Some(old)
        } else {
            None
        };
        let count = match u32::try_from(overlay.len()) {
            Ok(count) => count,
            Err(_) => {
                txn.overlay = self.restore_overlay_entries(overlay);
                self.txns.insert(session, txn);
                return Err(IoError::InvalidInput(
                    "batch exceeds u32::MAX ops".to_string(),
                ));
            }
        };
        let next_version = match self.next_commit_version() {
            Ok(v) => v,
            Err(err) => {
                txn.overlay = self.restore_overlay_entries(overlay);
                self.txns.insert(session, txn);
                return Err(err);
            }
        };
        let estimated = 5usize.saturating_add(overlay.len().saturating_mul(64));
        let append = self.append_wal_with(estimated, |buf| {
            buf.push(OP_BATCH);
            buf.extend_from_slice(&count.to_le_bytes());
            for (key, entry) in &overlay.entries {
                match &entry.value {
                    Some(value) => encode_put_into(buf, key.as_slice(), value)?,
                    None => encode_delete_into(buf, key.as_slice())?,
                }
            }
            Ok(())
        });
        if let Err(err) = append {
            txn.overlay = self.restore_overlay_entries(overlay);
            self.txns.insert(session, txn);
            return Err(err);
        }
        for (key, entry) in overlay.entries {
            memtable_set(
                &mut self.memtable,
                &mut self.memtable_bytes,
                &mut self.memtable_bloom,
                key,
                entry.value,
            );
        }
        if let Some(old_values) = old_values {
            self.record_commit(old_values, next_version);
        } else {
            self.commit_version = next_version;
        }
        self.prune_commit_history();
        Ok(())
    }

    /// Discards all buffered writes and savepoints.
    pub fn rollback_transaction(&mut self) {
        let session = self.active_session;
        self.rollback_transaction_for(session);
    }

    pub fn rollback_transaction_for(&mut self, session: u64) {
        if self.txns.remove(&session).is_some() {
            self.mark_mutated();
        }
        self.prune_commit_history();
    }

    pub fn create_savepoint_for(&mut self, session: u64, name: &str) -> bool {
        let Some(txn) = self.txns.get_mut(&session) else {
            return false;
        };
        txn.savepoints
            .push((name.to_string(), txn.overlay.clone()));
        true
    }

    pub fn create_savepoint(&mut self, name: &str) -> bool {
        let session = self.active_session;
        self.create_savepoint_for(session, name)
    }

    /// Rolls back to the most recent savepoint with `name`, keeping that savepoint active.
    pub fn rollback_to_savepoint_for(&mut self, session: u64, name: &str) -> bool {
        let Some(txn) = self.txns.get_mut(&session) else {
            return false;
        };
        let Some(pos) = txn
            .savepoints
            .iter()
            .rposition(|(savepoint, _)| savepoint == name)
        else {
            return false;
        };
        txn.overlay = txn.savepoints[pos].1.clone();
        txn.savepoints.truncate(pos + 1);
        txn.aborted = false;
        self.mark_mutated();
        true
    }

    pub fn rollback_to_savepoint(&mut self, name: &str) -> bool {
        let session = self.active_session;
        self.rollback_to_savepoint_for(session, name)
    }

    /// Releases the most recent `name` savepoint and every savepoint created after it.
    pub fn release_savepoint_for(&mut self, session: u64, name: &str) -> bool {
        let Some(txn) = self.txns.get_mut(&session) else {
            return false;
        };
        let Some(pos) = txn
            .savepoints
            .iter()
            .rposition(|(savepoint, _)| savepoint == name)
        else {
            return false;
        };
        txn.savepoints.truncate(pos);
        true
    }

    pub fn release_savepoint(&mut self, name: &str) -> bool {
        let session = self.active_session;
        self.release_savepoint_for(session, name)
    }

    fn wal_ref(&self) -> &Wal<E> {
        self.wal.as_ref().expect("LsmStore WAL handle missing")
    }

    fn wal_mut(&mut self) -> &mut Wal<E> {
        self.wal.as_mut().expect("LsmStore WAL handle missing")
    }

    fn sync_wal_retry(&mut self) -> IoResult<()> {
        loop {
            match self.wal_mut().sync() {
                Err(IoError::Interrupted) => continue,
                other => return other,
            }
        }
    }

    pub fn config(&self) -> LsmConfig {
        self.config
    }

    fn append_wal_with<F>(&mut self, payload_capacity: usize, encode: F) -> IoResult<()>
    where
        F: FnOnce(&mut Vec<u8>) -> IoResult<()>,
    {
        if self.wal_capture.is_some() {
            let mut payload = Vec::with_capacity(payload_capacity);
            encode(&mut payload)?;
            self.append_wal_raw(&payload)?;
            return Ok(());
        }
        self.wal_mut().append_with(payload_capacity, encode)?;
        self.unsynced_frames = self.unsynced_frames.saturating_add(1);
        let should_sync = match self.config.sync_policy {
            SyncPolicy::OnFlush => false,
            SyncPolicy::Always => true,
            SyncPolicy::EveryN { frames } => self.unsynced_frames >= frames,
        };
        if should_sync {
            self.sync_wal_retry()?;
            self.unsynced_frames = 0;
        }
        self.mark_mutated();
        Ok(())
    }

    fn append_wal_raw(&mut self, payload: &[u8]) -> IoResult<u64> {
        let lsn = self.wal_mut().append(payload)?;
        if let Some(capture) = self.wal_capture.as_mut() {
            capture.push(WalFrame {
                lsn,
                payload: payload.to_vec(),
            });
        }
        self.unsynced_frames = self.unsynced_frames.saturating_add(1);
        let should_sync = match self.config.sync_policy {
            SyncPolicy::OnFlush => false,
            SyncPolicy::Always => true,
            SyncPolicy::EveryN { frames } => self.unsynced_frames >= frames,
        };
        if should_sync {
            self.wal_mut().sync()?;
            self.unsynced_frames = 0;
        }
        self.mark_mutated();
        Ok(lsn)
    }

    /// Starts recording exact WAL frames appended until `take_wal_capture`.
    pub fn begin_wal_capture(&mut self) {
        self.wal_capture = Some(Vec::new());
    }

    /// Ends capture and returns all frames recorded since `begin_wal_capture`.
    pub fn take_wal_capture(&mut self) -> Vec<WalFrame> {
        self.wal_capture.take().unwrap_or_default()
    }

    /// Ends capture without returning frames.
    pub fn cancel_wal_capture(&mut self) {
        self.wal_capture = None;
    }

    /// Applies a committed WAL mutation payload exactly as WAL recovery would,
    /// appending the same raw payload to this store's WAL and returning its local LSN.
    /// Used by synchronous standby replication; does not stage into an active local
    /// transaction overlay.
    pub fn apply_replicated_wal_frame(&mut self, payload: &[u8]) -> IoResult<u64> {
        if payload.is_empty() {
            return Err(IoError::InvalidInput(
                "empty replicated WAL frame".to_string(),
            ));
        }
        let ops = decode_wal_payload(payload)?;
        if ops.is_empty() {
            return Err(IoError::InvalidInput(
                "replicated WAL frame has no mutations".to_string(),
            ));
        }
        if !self.txns.is_empty() {
            self.resolve_deferred_bases()?;
        }
        let batch = WriteBatch::from_ops(ops);
        let old_values = if !self.txns.is_empty() {
            Some(self.capture_old_values(&batch)?)
        } else {
            None
        };
        let next_version = self.next_commit_version()?;
        let lsn = self.append_wal_raw(payload)?;
        for op in batch.into_ops() {
            match op {
                BatchOp::Put { key, value } => {
                    memtable_set(
                        &mut self.memtable,
                        &mut self.memtable_bytes,
                        &mut self.memtable_bloom,
                        MemKey::from_vec(key),
                        Some(value),
                    );
                }
                BatchOp::Delete { key } => {
                    memtable_set(
                        &mut self.memtable,
                        &mut self.memtable_bytes,
                        &mut self.memtable_bloom,
                        MemKey::from_vec(key),
                        None,
                    );
                }
                BatchOp::DeleteRange { start, end } => {
                    let keys = visible_range_keys(&self.tables, &self.memtable, &start, &end)?;
                    for key in keys {
                        memtable_set(
                            &mut self.memtable,
                            &mut self.memtable_bytes,
                            &mut self.memtable_bloom,
                            MemKey::from_vec(key),
                            None,
                        );
                    }
                }
            }
        }
        if let Some(old_values) = old_values {
            self.record_commit(old_values, next_version);
        } else {
            self.commit_version = next_version;
        }
        Ok(lsn)
    }

    /// Returns every live committed key/value pair in ascending key order.
    pub fn scan_all_committed(&self) -> IoResult<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut merged: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
        for table in &self.tables {
            for (idx, _) in table.blocks.iter().enumerate() {
                let block = self.block_cache.get_block(table, idx)?;
                for entry in &block.entries {
                    merged.insert(
                        block.key(entry).to_vec(),
                        block.value(entry).map(|v| v.to_vec()),
                    );
                }
            }
        }
        for (key, value) in &self.memtable {
            merged.insert(key.to_vec(), value.clone());
        }
        Ok(merged
            .into_iter()
            .filter_map(|(key, value)| value.map(|value| (key, value)))
            .collect())
    }

    /// Deterministic CRC32C over the full sorted live key/value state.
    pub fn committed_state_checksum(&self) -> IoResult<u64> {
        let pairs = self.scan_all_committed()?;
        let mut hasher = Crc32c::new();
        for (key, value) in &pairs {
            hasher.update(&(key.len() as u64).to_le_bytes());
            hasher.update(key);
            hasher.update(&(value.len() as u64).to_le_bytes());
            hasher.update(value);
        }
        let crc = hasher.finalize() as u64;
        Ok(crc ^ ((pairs.len() as u64).rotate_left(32)))
    }

    pub fn checkpoint_lsn(&self) -> u64 {
        self.checkpoint_lsn
    }

    pub fn wal_generation(&self) -> u64 {
        self.wal_generation
    }

    /// Latest LSN written to the active WAL segment (equals `checkpoint_lsn` when empty).
    pub fn latest_lsn(&self) -> u64 {
        self.wal_ref().last_lsn()
    }

    pub fn storage_prefix(&self) -> &str {
        &self.prefix
    }

    /// Ids of the active SSTables in oldest-to-newest order.
    pub fn active_sst_ids(&self) -> Vec<u64> {
        self.tables.iter().map(|table| table.id).collect()
    }

    pub fn memtable_len(&self) -> usize {
        self.memtable.len()
    }

    pub fn sst_entry_count(&self) -> u64 {
        self.tables.iter().map(|t| t.entry_count).sum()
    }

    pub fn active_sstable_count(&self) -> usize {
        self.tables.len()
    }

    pub fn memtable_bytes(&self) -> usize {
        self.memtable_bytes
    }

    /// Enables or disables automatic memtable flushing when the estimated memtable
    /// bytes reach `threshold` (takes effect at the next explicit flush hook).
    pub fn set_auto_flush_threshold(&mut self, threshold: Option<usize>) {
        self.auto_flush_threshold_bytes = threshold;
    }

    pub fn default_auto_flush_threshold() -> usize {
        DEFAULT_AUTO_FLUSH_BYTES
    }

    pub fn should_auto_flush(&self) -> bool {
        self.auto_flush_threshold_bytes
            .is_some_and(|limit| self.memtable_bytes >= limit)
    }

    /// Exports all committed live key/value pairs as a CRC32C-verified snapshot
    /// stamped at `latest_lsn()`. Used for online HA snapshot bootstrap.
    pub fn export_snapshot_bytes(&self) -> IoResult<(u64, Vec<u8>)> {
        let lsn = self.latest_lsn();
        let data: BTreeMap<Vec<u8>, Vec<u8>> = self.scan_all_committed()?.into_iter().collect();
        let bytes = crate::encode_snapshot_bytes(lsn, &data)?;
        Ok((lsn, bytes))
    }

    /// Replaces the committed LSM state with a verified snapshot at `snapshot_lsn`,
    /// atomically rotating the manifest and starting a fresh WAL at `snapshot_lsn + 1`.
    pub fn install_snapshot_bytes(
        &mut self,
        env: &mut E,
        snapshot_lsn: u64,
        bytes: &[u8],
    ) -> IoResult<()> {
        let (_lsn, data) = crate::decode_snapshot_bytes(bytes, Some(snapshot_lsn))?;
        if !self.txns.is_empty() {
            return Err(IoError::InvalidInput(
                "cannot install snapshot while transactions are active".to_string(),
            ));
        }
        let wal_start = snapshot_lsn
            .checked_add(1)
            .ok_or_else(|| IoError::InvalidInput("snapshot LSN overflow".to_string()))?;
        let new_gen = self
            .wal_generation
            .checked_add(1)
            .ok_or_else(|| IoError::InvalidInput("LSM wal_generation overflow".to_string()))?;
        let mut next_sst_id = self.next_sst_id.max(1);
        let mut new_tables = Vec::new();
        if !data.is_empty() {
            let id = next_sst_id;
            next_sst_id = next_sst_id
                .checked_add(1)
                .ok_or_else(|| IoError::InvalidInput("LSM sst id overflow".to_string()))?;
            let mut memtable: BTreeMap<MemKey, Option<Vec<u8>>> = BTreeMap::new();
            for (key, value) in data {
                memtable.insert(MemKey::from_vec(key), Some(value));
            }
            let (table, _) = write_flush_sst(env, &self.prefix, id, &memtable)?;
            new_tables.push(table);
        }
        let active_ids: Vec<u64> = new_tables.iter().map(|t| t.id).collect();
        let new_wal_path = wal_segment_path(&self.prefix, new_gen);
        let (new_wal, existing, _) = Wal::open_from(env, &new_wal_path, wal_start)?;
        debug_assert!(existing.is_empty());
        let manifest = Manifest {
            wal_generation: new_gen,
            checkpoint_lsn: snapshot_lsn,
            active_ssts: active_ids,
            next_sst_id,
        };
        let old_table_paths: Vec<String> = self.tables.iter().map(|t| t.path.clone()).collect();
        let old_gen = self.wal_generation;
        write_manifest_atomic(env, &self.prefix, &manifest, self.config.manifest_backup)?;

        self.wal = Some(new_wal);
        self.wal_generation = new_gen;
        self.checkpoint_lsn = snapshot_lsn;
        self.next_sst_id = next_sst_id;
        self.tables = new_tables;
        self.memtable.clear();
        self.memtable_bytes = 0;
        self.memtable_bloom.fill(0);
        self.block_cache.clear();
        self.unsynced_frames = 0;
        self.commit_history.clear();
        self.mark_mutated();

        if !self.config.manifest_backup {
            for path in old_table_paths {
                let _ = env.remove_file(&path);
            }
            let _ = env.remove_file(&wal_segment_path(&self.prefix, old_gen));
        }
        Ok(())
    }

    /// Flushes the memtable into a new SSTable, rotates the WAL, and compacts all active
    /// SSTables into one when their count exceeds the configured threshold.
    pub fn checkpoint(&mut self, env: &mut E) -> IoResult<CheckpointStats> {
        if self.unsynced_frames > 0 {
            self.sync_wal_retry()?;
            self.unsynced_frames = 0;
        }
        let ckpt_lsn = self.wal_ref().last_lsn();
        if self.memtable.is_empty() && self.checkpoint_lsn == ckpt_lsn {
            return Ok(CheckpointStats {
                checkpoint_lsn: ckpt_lsn,
                wal_generation: self.wal_generation,
                entries_written: self.sst_entry_count() as usize,
            });
        }

        assert!(self.wal_generation >= 1);
        assert!(
            self.wal_ref().last_lsn() >= self.checkpoint_lsn,
            "active WAL must not precede checkpoint LSN"
        );
        let new_gen = self
            .wal_generation
            .checked_add(1)
            .ok_or_else(|| IoError::InvalidInput("LSM wal_generation overflow".to_string()))?;
        assert_eq!(new_gen, self.wal_generation + 1);

        let old_gen = self.wal_generation;
        let old_table_paths: Vec<String> = self.tables.iter().map(|t| t.path.clone()).collect();
        let mut next_sst_id = self.next_sst_id;
        assert!(next_sst_id >= 1);
        let mut entries_written = 0usize;

        let mut new_flushed_table: Option<SstTable<E>> = None;
        if !self.memtable.is_empty() {
            let id = next_sst_id;
            next_sst_id = next_sst_id
                .checked_add(1)
                .ok_or_else(|| IoError::InvalidInput("LSM sst id overflow".to_string()))?;
            let (table, written) = write_flush_sst(env, &self.prefix, id, &self.memtable)?;
            new_flushed_table = Some(table);
            entries_written = written as usize;
        }

        let total_tables = self.tables.len() + usize::from(new_flushed_table.is_some());
        let compaction_plan: Option<(usize, Option<u64>)> = match self.config.compaction {
            CompactionStrategy::SizeTiered { max_tables } => {
                (total_tables > max_tables).then_some((total_tables, None))
            }
            CompactionStrategy::Incremental {
                max_tables,
                merge_tables,
            } => (total_tables > max_tables)
                .then(|| (merge_tables.min(total_tables), None)),
            CompactionStrategy::Leveled {
                l0_max_tables,
                base_max_tables,
                target_sst_bytes,
            } => (total_tables > l0_max_tables + base_max_tables).then(|| {
                (
                    total_tables - l0_max_tables,
                    (target_sst_bytes > 0).then_some(target_sst_bytes as u64),
                )
            }),
        };

        let mut compacted_outputs: Option<(usize, Vec<SstTable<E>>)> = None;
        if let Some((merge_end, max_output_bytes)) = compaction_plan {
            let (outputs, written) = {
                let mut refs: Vec<&SstTable<E>> = self.tables.iter().collect();
                if let Some(table) = &new_flushed_table {
                    refs.push(table);
                }
                merge_sstables(
                    env,
                    &self.prefix,
                    &mut next_sst_id,
                    &refs[..merge_end],
                    true,
                    max_output_bytes,
                )?
            };
            entries_written = written as usize;
            compacted_outputs = Some((merge_end, outputs));
        }

        let active_ids: Vec<u64> = if let Some((merge_end, outputs)) = &compacted_outputs {
            let mut ids: Vec<u64> = outputs.iter().map(|table| table.id).collect();
            let n = self.tables.len();
            if *merge_end <= n {
                ids.extend(self.tables[*merge_end..].iter().map(|table| table.id));
                if let Some(table) = &new_flushed_table {
                    ids.push(table.id);
                }
            }
            ids
        } else {
            let mut ids: Vec<u64> = self.tables.iter().map(|table| table.id).collect();
            if let Some(table) = &new_flushed_table {
                ids.push(table.id);
            }
            ids
        };

        let manifest = Manifest {
            wal_generation: new_gen,
            checkpoint_lsn: ckpt_lsn,
            active_ssts: active_ids,
            next_sst_id,
        };
        let new_wal_path = wal_segment_path(&self.prefix, new_gen);
        // Create/sync the new generation's WAL header before the manifest commit so a
        // post-commit WAL failure cannot leave disk pointing at a generation the live
        // in-memory store is not writing to.
        let (new_wal, existing, _) = Wal::open_from(env, &new_wal_path, ckpt_lsn + 1)?;
        debug_assert!(existing.is_empty());
        write_manifest_atomic(env, &self.prefix, &manifest, self.config.manifest_backup)?;

        self.wal = Some(new_wal);
        self.wal_generation = new_gen;
        self.checkpoint_lsn = ckpt_lsn;
        self.next_sst_id = next_sst_id;
        if let Some((merge_end, outputs)) = compacted_outputs {
            let mut old_tables = std::mem::take(&mut self.tables);
            let n = old_tables.len();
            let mut final_tables = outputs;
            if merge_end <= n {
                final_tables.extend(old_tables.split_off(merge_end));
                if let Some(table) = new_flushed_table.take() {
                    final_tables.push(table);
                }
            }
            self.tables = final_tables;
        } else if let Some(table) = new_flushed_table.take() {
            self.tables.push(table);
        }
        self.memtable.clear();
        self.memtable_bytes = 0;
        // SST files are immutable, but compaction/flush replaced table ids and
        // may have removed files; drop all cached blocks to avoid stale entries.
        self.block_cache.clear();
        self.memtable_bloom.fill(0);

        let active_paths: std::collections::BTreeSet<String> = self
            .tables
            .iter()
            .map(|table| table.path.clone())
            .collect();
        let mut protected_paths = active_paths;
        if self.config.manifest_backup {
            protected_paths.extend(old_table_paths.into_iter());
        }
        let sst_prefix = format!("{}.sst.", self.prefix);
        for path in env.list_files() {
            if path.starts_with(&sst_prefix) && !protected_paths.contains(&path) {
                let _ = env.remove_file(&path);
            }
        }
        if self.config.manifest_backup {
            let wal_prefix = format!("{}.wal.", self.prefix);
            for path in env.list_files() {
                if path.starts_with(&wal_prefix) {
                    let keep = path == wal_segment_path(&self.prefix, new_gen)
                        || path == wal_segment_path(&self.prefix, old_gen);
                    if !keep {
                        let _ = env.remove_file(&path);
                    }
                }
            }
        } else {
            let _ = env.remove_file(&wal_segment_path(&self.prefix, old_gen));
        }

        Ok(CheckpointStats {
            checkpoint_lsn: ckpt_lsn,
            wal_generation: new_gen,
            entries_written,
        })
    }
}

impl<E: Environment> StorageEngine for LsmStore<E> {
    fn get(&self, key: &[u8]) -> IoResult<Option<Vec<u8>>> {
        if let Some(txn) = self.txns.get(&self.active_session) {
            if let Some(entry) = txn.overlay.get(key) {
                return Ok(entry.value.clone());
            }
            if let Some(snapshot_version) = txn.snapshot_version {
                return self.base_get_at_snapshot(key, snapshot_version);
            }
        }
        self.base_get_current(key)
    }

    fn put(&mut self, key: &[u8], value: &[u8]) -> IoResult<()> {
        let session = self.active_session;
        if self.txns.contains_key(&session) {
            return self.stage_txn_op(
                session,
                BatchOp::Put {
                    key: key.to_vec(),
                    value: value.to_vec(),
                },
            );
        }
        if !self.txns.is_empty() {
            self.resolve_deferred_bases()?;
        }
        let track_history = self.tracks_commit_history();
        let old = if track_history {
            Some(self.base_get_current(key)?)
        } else {
            None
        };
        let next_version = self.next_commit_version()?;
        self.append_wal_with(9 + key.len() + value.len(), |buf| {
            encode_put_into(buf, key, value)
        })?;
        memtable_set(
            &mut self.memtable,
            &mut self.memtable_bytes,
            &mut self.memtable_bloom,
            MemKey::from_slice(key),
            Some(value.to_vec()),
        );
        if let Some(old) = old {
            let mut changes = BTreeMap::new();
            changes.insert(key.to_vec(), old);
            self.record_commit(changes, next_version);
        } else {
            self.commit_version = next_version;
        }
        Ok(())
    }

    fn delete(&mut self, key: &[u8]) -> IoResult<()> {
        let session = self.active_session;
        if self.txns.contains_key(&session) {
            return self.stage_txn_op(
                session,
                BatchOp::Delete {
                    key: key.to_vec(),
                },
            );
        }
        if !self.txns.is_empty() {
            self.resolve_deferred_bases()?;
        }
        let track_history = self.tracks_commit_history();
        let old = if track_history {
            Some(self.base_get_current(key)?)
        } else {
            None
        };
        let next_version = self.next_commit_version()?;
        self.append_wal_with(5 + key.len(), |buf| encode_delete_into(buf, key))?;
        memtable_set(
            &mut self.memtable,
            &mut self.memtable_bytes,
            &mut self.memtable_bloom,
            MemKey::from_slice(key),
            None,
        );
        if let Some(old) = old {
            let mut changes = BTreeMap::new();
            changes.insert(key.to_vec(), old);
            self.record_commit(changes, next_version);
        } else {
            self.commit_version = next_version;
        }
        Ok(())
    }

    fn apply_batch(&mut self, batch: &WriteBatch) -> IoResult<()> {
        if batch.is_empty() {
            return Ok(());
        }
        let session = self.active_session;
        if self.txns.contains_key(&session) {
            return self.stage_txn_batch(session, batch);
        }
        self.apply_committed_batch(batch)
    }

    fn scan(&self, start: &[u8], end: &[u8]) -> IoResult<Vec<(Vec<u8>, Vec<u8>)>> {
        if start >= end {
            return Ok(Vec::new());
        }
        let Some(txn) = self.txns.get(&self.active_session) else {
            return self.base_scan_current_live(start, end);
        };
        let mut merged = if let Some(snapshot_version) = txn.snapshot_version {
            self.base_scan_at_snapshot(start, end, snapshot_version)?
        } else {
            self.base_scan_current(start, end)?
        };
        for (key, entry) in txn
            .overlay
            .range::<[u8], _>((Bound::Included(start), Bound::Excluded(end)))
        {
            merged.insert(key.to_vec(), entry.value.clone());
        }
        let mut out = Vec::with_capacity(merged.len());
        for (key, value) in merged {
            if let Some(value) = value {
                out.push((key, value));
            }
        }
        Ok(out)
    }

    fn flush(&mut self) -> IoResult<()> {
        self.sync_wal_retry()?;
        self.unsynced_frames = 0;
        Ok(())
    }
}

fn verify_manifest_ssts<E: Environment>(
    env: &mut E,
    prefix: &str,
    manifest: &Manifest,
) -> Result<(), (u64, String)> {
    for id in &manifest.active_ssts {
        let path = sst_path(prefix, *id);
        if !env.file_exists(&path) {
            return Err((*id, "file missing".to_string()));
        }
        match SstTable::load(env, *id, path) {
            Ok(table) => {
                if let Err(err) = table.verify_all() {
                    return Err((*id, err.to_string()));
                }
            }
            Err(err) => return Err((*id, err.to_string())),
        }
    }
    Ok(())
}

fn sst_file_prefix(prefix: &str) -> String {
    format!("{prefix}.sst.")
}

fn tmp_file_matches(prefix: &str, path: &str) -> bool {
    path.starts_with(&format!("{prefix}.")) && path.ends_with(".tmp")
}

/// Non-mutating scrub/verify for an `LsmStore` prefix: manifest, active SST
/// header/footer/metadata/block CRCs, active WAL frames, and orphan/tmp files.
pub fn verify_lsm_store<E: Environment>(
    env: &mut E,
    prefix: &str,
    ) -> IoResult<StorageVerifyReport> {
    let mut report = StorageVerifyReport::default();
    let mut issues: Vec<VerifyIssue> = Vec::new();
    let m_path = manifest_path(prefix);
    let mut allowed_sst_paths: std::collections::BTreeSet<String> =
        std::collections::BTreeSet::new();
    let sst_files_present = env
        .list_files()
        .into_iter()
        .any(|path| path.starts_with(&sst_file_prefix(prefix)));
    let manifest = if env.file_exists(&m_path) {
        match read_manifest(env, &m_path) {
            Ok(manifest) => {
                report.manifest_ok = true;
                Some(manifest)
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
    } else if sst_files_present {
        issues.push(VerifyIssue {
            file: m_path.clone(),
            kind: "manifest_missing".to_string(),
            detail: "SST files exist without a manifest".to_string(),
        });
        None
    } else if env
        .list_files()
        .into_iter()
        .any(|path| path.starts_with(&format!("{prefix}.wal.")))
    {
        report.manifest_ok = true;
        Some(Manifest {
            wal_generation: 1,
            checkpoint_lsn: 0,
            active_ssts: Vec::new(),
            next_sst_id: 1,
        })
    } else {
        report.manifest_ok = true;
        None
    };

    if let Some(manifest) = manifest {
        report.active_ssts = manifest.active_ssts.len();
        for id in &manifest.active_ssts {
            let path = sst_path(prefix, *id);
            allowed_sst_paths.insert(path.clone());
            if !env.file_exists(&path) {
                issues.push(VerifyIssue {
                    file: path,
                    kind: "sst_missing".to_string(),
                    detail: format!("active SST table {id} is missing"),
                });
                continue;
            }
            match SstTable::load(env, *id, path.clone()) {
                Ok(table) => {
                    report.checked_ssts += 1;
                    if let Err(err) = table.verify_all() {
                        issues.push(VerifyIssue {
                            file: path,
                            kind: "sst_corrupt".to_string(),
                            detail: err.to_string(),
                        });
                    }
                }
                Err(err) => issues.push(VerifyIssue {
                    file: path,
                    kind: "sst_corrupt".to_string(),
                    detail: err.to_string(),
                }),
            }
        }
        let start_lsn = manifest
            .checkpoint_lsn
            .checked_add(1)
            .ok_or_else(|| IoError::InvalidInput("LSM checkpoint_lsn overflow".to_string()));
        match start_lsn {
            Ok(start_lsn) => {
                let w_path = wal_segment_path(prefix, manifest.wal_generation);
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
            Err(err) => issues.push(VerifyIssue {
                file: m_path.clone(),
                kind: "manifest".to_string(),
                detail: err.to_string(),
            }),
        }
    }

    let backup = if env.file_exists(&manifest_backup_path(prefix)) {
        read_manifest(env, &manifest_backup_path(prefix)).ok()
    } else {
        None
    };
    if let Some(backup) = backup {
        for id in &backup.active_ssts {
            allowed_sst_paths.insert(sst_path(prefix, *id));
        }
    }
    let sst_prefix = sst_file_prefix(prefix);
    for path in env.list_files() {
        if tmp_file_matches(prefix, &path) {
            issues.push(VerifyIssue {
                file: path,
                kind: "tmp_file".to_string(),
                detail: "stale temporary file".to_string(),
            });
        } else if path.starts_with(&sst_prefix) && !allowed_sst_paths.contains(&path) {
            issues.push(VerifyIssue {
                file: path,
                kind: "orphan_sst".to_string(),
                detail: "SST file not referenced by manifest or backup".to_string(),
            });
        }
    }
    report.issues = issues;
    Ok(report)
}

/// Repairs an `LsmStore` prefix: removes `.tmp` files, falls back to the backup
/// manifest if the primary manifest is corrupt, optionally drops corrupt SSTs
/// (`salvage_corrupt_ssts`), truncates a torn/corrupt active WAL tail, and
/// optionally removes orphaned files. Returns a clear error when corruption
/// cannot be repaired safely.
pub fn repair_lsm_store<E: Environment>(
    env: &mut E,
    prefix: &str,
    options: RepairOptions,
) -> IoResult<RepairReport> {
    crate::validate_storage_prefix(prefix)?;
    let mut report = RepairReport::default();
    for path in env.list_files() {
        if tmp_file_matches(prefix, &path) && env.remove_file(&path).is_ok() {
            report.removed_tmp_files += 1;
        }
    }

    let m_path = manifest_path(prefix);
    let b_path = manifest_backup_path(prefix);
    let primary: Option<Result<Manifest, String>> = if env.file_exists(&m_path) {
        Some(read_manifest(env, &m_path).map_err(|err| err.to_string()))
    } else {
        None
    };
    let backup: Option<Result<Manifest, String>> = if env.file_exists(&b_path) {
        Some(read_manifest(env, &b_path).map_err(|err| err.to_string()))
    } else {
        None
    };

    let primary_ok = matches!(
        &primary,
        Some(Ok(manifest)) if verify_manifest_ssts(env, prefix, manifest).is_ok()
    );
    let backup_ok = matches!(
        &backup,
        Some(Ok(manifest)) if verify_manifest_ssts(env, prefix, manifest).is_ok()
    );

    let manifest = if primary_ok {
        match &primary {
            Some(Ok(manifest)) => manifest.clone(),
            _ => unreachable!("primary manifest checked above"),
        }
    } else if backup_ok {
        match &backup {
            Some(Ok(manifest)) => {
                report.manifest_recovered_from_backup = true;
                manifest.clone()
            }
            _ => unreachable!("backup manifest checked above"),
        }
    } else if let Some(Ok(manifest)) = &primary {
        if !options.salvage_corrupt_ssts {
            let (id, detail) = verify_manifest_ssts(env, prefix, manifest)
                .expect_err("primary manifest SST verification failed");
            return Err(IoError::InvalidInput(format!(
                "LSM SST table {id} is corrupt ({detail}); enable salvage_corrupt_ssts to drop it"
            )));
        }
        // Salvage: drop tables that fail full verification.
        let mut kept = Vec::new();
        for id in &manifest.active_ssts {
            let path = sst_path(prefix, *id);
            let ok = env.file_exists(&path)
                && SstTable::load(env, *id, path)
                    .and_then(|table| table.verify_all())
                    .is_ok();
            if ok {
                kept.push(*id);
            } else {
                report.dropped_corrupt_ssts.push(*id);
            }
        }
        let mut salvaged = manifest.clone();
        salvaged.active_ssts = kept;
        salvaged
    } else {
        let files = env.list_files();
        let sst_files: Vec<String> = files
            .iter()
            .filter(|path| path.starts_with(&sst_file_prefix(prefix)))
            .cloned()
            .collect();
        let implicit_wal_ok = primary.is_none()
            && backup.is_none()
            && files
                .iter()
                .any(|path| path == &wal_segment_path(prefix, 1));
        if (primary.is_none() && sst_files.is_empty()) || implicit_wal_ok {
            let has_wal = files
                .iter()
                .any(|path| path.starts_with(&format!("{prefix}.wal.")));
            if !has_wal {
                return Ok(RepairReport {
                    removed_tmp_files: report.removed_tmp_files,
                    ..RepairReport::default()
                });
            }
            // No manifest was ever committed (crash during first checkpoint), or this is
            // a fresh WAL-only store: WAL generation 1 is the source of truth and any
            // unreferenced SSTs are failed-checkpoint orphans.
            Manifest {
                wal_generation: 1,
                checkpoint_lsn: 0,
                active_ssts: Vec::new(),
                next_sst_id: 1,
            }
        } else {
            let primary_err = match &primary {
                Some(Err(err)) => err.clone(),
                Some(Ok(_)) => String::from("manifest SST verification failed"),
                None => "primary manifest missing".to_string(),
            };
            if let Some(Err(err)) = &backup {
                return Err(IoError::InvalidInput(format!(
                    "LSM manifest unrecoverable: primary: {primary_err}; backup: {err}"
                )));
            }
            if primary.is_none() {
                return Err(IoError::InvalidInput(
                    "LSM manifest missing with orphan SST files; cannot safely recover".to_string(),
                ));
            }
            return Err(IoError::InvalidInput(format!(
                "LSM manifest unrecoverable: {primary_err}"
            )));
        }
    };

    let start_lsn = manifest
        .checkpoint_lsn
        .checked_add(1)
        .ok_or_else(|| IoError::InvalidInput("LSM checkpoint_lsn overflow".to_string()))?;
    let w_path = wal_segment_path(prefix, manifest.wal_generation);
    if env.file_exists(&w_path) {
        let inspection = inspect_wal(env, &w_path, start_lsn)?;
        report.wal_corruption_detected |= inspection.corruption_detected;
        let (_wal, _records, stats) = Wal::open_from(env, &w_path, start_lsn)?;
        report.truncated_wal_bytes = stats.truncated_bytes;
        report.wal_corruption_detected |= stats.corruption_detected;
    } else {
        let (_wal, _records, _stats) = Wal::open_from(env, &w_path, start_lsn)?;
    }

    if report.manifest_recovered_from_backup || !report.dropped_corrupt_ssts.is_empty() {
        let encoded = encode_manifest(&manifest);
        write_bytes_atomic(env, &manifest_tmp_path(prefix), &m_path, &encoded)?;
    }

    if options.remove_orphans {
        let mut protected: std::collections::BTreeSet<String> = manifest
            .active_ssts
            .iter()
            .map(|id| sst_path(prefix, *id))
            .collect();
        if let Some(Ok(backup)) = backup {
            for id in &backup.active_ssts {
                protected.insert(sst_path(prefix, *id));
            }
        }
        let sst_prefix = sst_file_prefix(prefix);
        for path in env.list_files() {
            if path.starts_with(&sst_prefix)
                && !path.ends_with(".tmp")
                && !protected.contains(&path)
                && env.remove_file(&path).is_ok()
            {
                report.removed_orphan_files += 1;
            }
        }
    }

    report.remaining_issues = verify_lsm_store(env, prefix)?.issues;
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::EncodedBatch;
    use axion_hal::{DeterministicRng, FaultConfig, SimEnv};

    #[test]
    fn test_memkey_preserves_lexicographic_order_inline_and_long() {
        let mut keys: Vec<Vec<u8>> = vec![
            b"a".to_vec(),
            b"a\0".to_vec(),
            b"a\0\0".to_vec(),
            b"a\0b".to_vec(),
            b"a\x00".iter().copied().collect(),
        ];
        let mut k28 = vec![b'x'; 28];
        keys.push(k28.clone());
        k28.push(0);
        keys.push(k28.clone());
        let mut k28b = vec![b'x'; 28];
        k28b.push(1);
        keys.push(k28b);
        let mut k28c = vec![b'x'; 28];
        k28c.push(0);
        k28c.push(0);
        keys.push(k28c);
        let mut long_a = vec![b'x'; 40];
        long_a[39] = 2;
        keys.push(long_a);
        let mut sorted = keys.clone();
        sorted.sort();
        for a in &keys {
            for b in &keys {
                let ka = MemKey::from_slice(a);
                let kb = MemKey::from_slice(b);
                assert_eq!(ka.cmp(&kb), a.cmp(b), "cmp mismatch {a:?} vs {b:?}");
                assert_eq!(ka == kb, a == b, "eq mismatch");
                let va = MemKey::from_vec(a.clone());
                assert_eq!(va.as_slice(), a.as_slice());
                assert_eq!(va.cmp(&kb), a.cmp(b));
            }
        }
        let from_sorted: Vec<_> = sorted.iter().map(|k| MemKey::from_slice(k)).collect();
        for pair in from_sorted.windows(2) {
            assert!(pair[0] <= pair[1]);
        }
    }

    #[test]
    fn test_encoded_batch_payload_matches_write_batch_and_applies() {
        let mut wb = WriteBatch::new();
        wb.put(b"a".to_vec(), b"1".to_vec());
        wb.put(b"bb".to_vec(), Vec::new());
        wb.delete(b"c".to_vec());
        wb.delete_range(b"d".to_vec(), b"f".to_vec());
        let mut enc = EncodedBatch::new();
        enc.put(b"a", b"1").unwrap();
        enc.put(b"bb", b"").unwrap();
        enc.delete(b"c").unwrap();
        enc.delete_range(b"d", b"f").unwrap();
        let mut tail = EncodedBatch::new();
        tail.put(b"z", b"9").unwrap();
        enc.append(&tail).unwrap();
        wb.put(b"z".to_vec(), b"9".to_vec());
        let mut expected = Vec::new();
        encode_batch_into(&mut expected, &wb).unwrap();
        assert_eq!(enc.into_payload(), expected);

        let mut env_a = SimEnv::new(9321, FaultConfig::lossless());
        let mut a = LsmStore::open(&mut env_a, "eb").unwrap();
        let mut batch = WriteBatch::new();
        batch.put(b"k1".to_vec(), b"v1".to_vec());
        batch.put(b"k2".to_vec(), b"v2".to_vec());
        batch.delete(b"k1".to_vec());
        batch.put(b"k3".to_vec(), b"v3".to_vec());
        a.apply_batch_owned(batch.clone()).unwrap();

        let mut enc2 = EncodedBatch::new();
        for op in batch.ops() {
            match op {
                BatchOp::Put { key, value } => enc2.put(key, value).unwrap(),
                BatchOp::Delete { key } => enc2.delete(key).unwrap(),
                BatchOp::DeleteRange { start, end } => enc2.delete_range(start, end).unwrap(),
            }
        }
        let mut env_b = SimEnv::new(9321, FaultConfig::lossless());
        let mut b = LsmStore::open(&mut env_b, "eb").unwrap();
        b.apply_encoded_batch_owned(enc2.into_payload()).unwrap();
        assert_eq!(
            a.scan(b"k0", b"k9").unwrap(),
            b.scan(b"k0", b"k9").unwrap()
        );

        let mut bad = EncodedBatch::new();
        bad.put(b"k4", b"v4").unwrap();
        let mut payload = bad.into_payload();
        payload.pop();
        assert!(b.apply_encoded_batch_owned(payload).is_err());
        assert_eq!(b.get(b"k4").unwrap(), None);
    }

    #[test]
    fn test_lsm_metadata_decoders_fuzz_never_panic() {
        let mut rng = DeterministicRng::new(0xF00D_0425);
        for _ in 0..3_000u64 {
            let len = rng.gen_range(256) as usize;
            let mut bytes = vec![0u8; len];
            rng.fill_bytes(&mut bytes);
            let _ = decode_manifest(&bytes);
            let _ = decode_wal_payload(&bytes);
        }

        let manifest = Manifest {
            wal_generation: 3,
            checkpoint_lsn: 99,
            active_ssts: vec![1, 2, 3],
            next_sst_id: 4,
        };
        let valid_manifest = encode_manifest(&manifest);
        for _ in 0..1_000u64 {
            let mut mutated = valid_manifest.clone();
            for _ in 0..(1 + rng.gen_range(4)) {
                let idx = rng.gen_range(mutated.len() as u64) as usize;
                mutated[idx] ^= (1 + rng.gen_range(255)) as u8;
            }
            let _ = decode_manifest(&mutated);
        }
    }

    #[test]
    fn test_lsm_manifest_v2_and_v3_compatibility() {
        let manifest = Manifest {
            wal_generation: 5,
            checkpoint_lsn: 120,
            active_ssts: vec![7, 2, 9], // v3 allows compaction outputs out of id order
            next_sst_id: 10,
        };
        let encoded = encode_manifest(&manifest);
        assert_eq!(decode_manifest(&encoded).unwrap(), manifest);

        let encode_v2 = |active: &[u64]| -> Vec<u8> {
            let mut buf = Vec::new();
            buf.extend_from_slice(&MANIFEST_MAGIC.to_le_bytes());
            buf.extend_from_slice(&MANIFEST_VERSION_V2.to_le_bytes());
            buf.extend_from_slice(&4u64.to_le_bytes());
            buf.extend_from_slice(&50u64.to_le_bytes());
            buf.extend_from_slice(&10u64.to_le_bytes());
            buf.extend_from_slice(&(active.len() as u32).to_le_bytes());
            for id in active {
                buf.extend_from_slice(&id.to_le_bytes());
            }
            let crc = crc32c(&buf);
            buf.extend_from_slice(&crc.to_le_bytes());
            buf
        };
        let v2 = encode_v2(&[1, 2, 3]);
        let decoded = decode_manifest(&v2).unwrap();
        assert_eq!(decoded.active_ssts, vec![1, 2, 3]);
        assert_eq!(decoded.wal_generation, 4);
        assert_eq!(decoded.checkpoint_lsn, 50);
        assert_eq!(decoded.next_sst_id, 10);
        assert!(decode_manifest(&encode_v2(&[2, 1, 3])).is_err());
    }

    #[test]
    fn test_memkey_order_matches_slice_order_for_long_keys() {
        let mut keys: Vec<Vec<u8>> = vec![
            Vec::new(),
            vec![0],
            vec![0, 0],
            b"a".to_vec(),
            b"a\0".to_vec(),
            vec![b'a'; 27],
            vec![b'a'; 28],
            vec![b'a'; 29],
            {
                let mut k = vec![b'a'; 28];
                k.push(0);
                k
            },
            {
                let mut k = vec![b'b'; 40];
                k.extend_from_slice(b"tail");
                k
            },
            {
                let mut k = vec![b'b'; 40];
                k.extend_from_slice(b"tame");
                k
            },
            b"__cat:hseq".to_vec(),
            b"__cat:cdc:meta".to_vec(),
        ];
        for i in 0..200u32 {
            keys.push(format!("prefix-{i:04}-{}", "x".repeat((i as usize) % 37)).into_bytes());
            keys.push(format!("p{:04}tail{i:04}", i * 7919 % 1000).into_bytes());
        }
        let mut slice_sorted = keys.clone();
        slice_sorted.sort();
        let mut pair_sorted: Vec<(MemKey, Vec<u8>)> = keys
            .iter()
            .map(|key| (MemKey::from_slice(key), key.clone()))
            .collect();
        pair_sorted.sort_by(|a, b| a.0.cmp(&b.0));
        let from_mem: Vec<Vec<u8>> = pair_sorted.into_iter().map(|(_, key)| key).collect();
        assert_eq!(from_mem, slice_sorted);

        let mut vec_sorted: Vec<(MemKey, Vec<u8>)> = keys
            .into_iter()
            .map(|key| (MemKey::from_vec(key.clone()), key))
            .collect();
        vec_sorted.sort_by(|a, b| a.0.cmp(&b.0));
        let from_vec: Vec<Vec<u8>> = vec_sorted.into_iter().map(|(_, key)| key).collect();
        assert_eq!(from_vec, slice_sorted);
    }

    #[test]
    fn test_lsm_sst_decoder_fuzz_never_panics() {
        let mut env = SimEnv::new(9300, FaultConfig::lossless());
        let mut memtable = BTreeMap::new();
        for i in 0..60u32 {
            memtable.insert(
                MemKey::from_vec(format!("k:{i:03}").into_bytes()),
                Some(vec![(i % 251) as u8; 24 + (i as usize % 16)]),
            );
        }
        let (table, _) = write_flush_sst(&mut env, "valid", 1, &memtable).unwrap();
        drop(table);
        let valid_path = sst_path("valid", 1);
        let valid_file = env.open_file(&valid_path).unwrap();
        let valid_len = valid_file.len().unwrap() as usize;
        let mut valid_bytes = vec![0u8; valid_len];
        valid_file.read_exact_at(0, &mut valid_bytes).unwrap();
        drop(valid_file);

        let mut rng = DeterministicRng::new(0xF00D_0426);
        let path = sst_path("fuzz", 1);
        for case in 0..500u64 {
            env.reset_disk();
            let bytes = if case % 5 == 0 {
                let len = rng.gen_range(512) as usize;
                let mut raw = vec![0u8; len];
                rng.fill_bytes(&mut raw);
                if raw.len() >= SST_HEADER_SIZE {
                    raw[0..4].copy_from_slice(&SST_MAGIC.to_le_bytes());
                    raw[4..8].copy_from_slice(&SST_VERSION.to_le_bytes());
                }
                raw
            } else {
                let mut mutated = valid_bytes.clone();
                for _ in 0..(1 + rng.gen_range(6)) {
                    let idx = rng.gen_range(mutated.len() as u64) as usize;
                    mutated[idx] ^= (1 + rng.gen_range(255)) as u8;
                }
                if rng.gen_bool(1, 4) {
                    let cut = rng.gen_range(mutated.len() as u64) as usize;
                    mutated.truncate(cut);
                }
                mutated
            };
            let mut file = env.open_file(&path).unwrap();
            file.set_len(0).unwrap();
            if !bytes.is_empty() {
                file.write_all_at(0, &bytes).unwrap();
            }
            file.sync_all().unwrap();
            drop(file);

            if let Ok(table) = SstTable::load(&mut env, 1, path.clone()) {
                let _ = table.get_entry(b"k:000");
                let _ = table.get_entry(b"k:059");
                let _ = table.get_entry(b"missing");
                let _ = table.scan_range(b"", b"\xff");
            }
        }
    }

    fn cache_test_config(cache_blocks: usize, cache_bytes: usize) -> LsmConfig {
        LsmConfig {
            compaction: CompactionStrategy::SizeTiered { max_tables: 16 },
            cache_blocks,
            cache_bytes,
            ..LsmConfig::default()
        }
    }

    #[test]
    fn test_lsm_block_cache_blocks_eviction_and_shadowing() {
        let mut env = SimEnv::new(9401, FaultConfig::lossless());
        let config = cache_test_config(3, 64 * 1024);
        let mut store = LsmStore::open_with_config(&mut env, "cache_multi", config).unwrap();
        let mut expected: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();

        let mut batch = WriteBatch::new();
        for i in 0..120u32 {
            let key = format!("k:{i:04}").into_bytes();
            let value = vec![b'a' + (i % 26) as u8; 300];
            batch.put(key.clone(), value.clone());
            expected.insert(key, value);
        }
        store.apply_batch(&batch).unwrap();
        store.checkpoint(&mut env).unwrap();

        let mut batch = WriteBatch::new();
        for i in (0..120u32).filter(|i| i % 3 == 0) {
            let key = format!("k:{i:04}").into_bytes();
            let value = vec![b'z'; 280];
            batch.put(key.clone(), value.clone());
            expected.insert(key, value);
        }
        for i in (0..120u32).filter(|i| i % 7 == 0) {
            let key = format!("k:{i:04}").into_bytes();
            batch.delete(key.clone());
            expected.remove(&key);
        }
        for i in 120..180u32 {
            let key = format!("k:{i:04}").into_bytes();
            let value = vec![b'q'; 260];
            batch.put(key.clone(), value.clone());
            expected.insert(key, value);
        }
        store.apply_batch(&batch).unwrap();
        store.checkpoint(&mut env).unwrap();
        assert_eq!(store.active_sstable_count(), 2);

        let expected_rows: Vec<(Vec<u8>, Vec<u8>)> = expected
            .iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        assert_eq!(store.scan(b"k:", b"k;").unwrap(), expected_rows);
        assert_eq!(store.scan_committed(b"k:", b"k;").unwrap(), expected_rows);
        let mut visited = Vec::new();
        store
            .scan_visit::<IoError, _>(b"k:", b"k;", |key, value| {
                visited.push((key.to_vec(), value.to_vec()));
                Ok(())
            })
            .unwrap();
        assert_eq!(visited, expected_rows);
        let (entries, bytes) = store.block_cache.stats();
        assert!(entries > 0 && entries <= 3, "entries={entries}");
        assert!(bytes > 0 && bytes <= 64 * 1024, "bytes={bytes}");

        // Evicted blocks reload cleanly and newer SST tombstones/updates shadow older ones.
        assert_eq!(store.scan(b"k:", b"k;").unwrap(), expected_rows);
        assert_eq!(store.get(b"k:0000").unwrap(), None);
        for i in (0..180u32).step_by(5) {
            let key = format!("k:{i:04}").into_bytes();
            assert_eq!(store.get(&key).unwrap(), expected.get(&key).cloned());
        }
        let (entries, bytes) = store.block_cache.stats();
        assert!(entries > 0 && entries <= 3, "entries={entries}");
        assert!(bytes > 0 && bytes <= 64 * 1024, "bytes={bytes}");
    }

    #[test]
    fn test_lsm_block_cache_cleared_on_compaction_and_reopen() {
        let mut env = SimEnv::new(9402, FaultConfig::lossless());
        let config = LsmConfig {
            compaction: CompactionStrategy::SizeTiered { max_tables: 2 },
            cache_blocks: 64,
            ..LsmConfig::default()
        };
        let mut store = LsmStore::open_with_config(&mut env, "cache_compact", config).unwrap();
        let mut expected = BTreeMap::new();
        for round in 0..2u32 {
            let mut batch = WriteBatch::new();
            for i in 0..50u32 {
                let key = format!("k:{:04}:{:04}", round, i).into_bytes();
                let value = vec![b'a' + round as u8; 200];
                batch.put(key.clone(), value.clone());
                expected.insert(key, value);
            }
            store.apply_batch(&batch).unwrap();
            store.checkpoint(&mut env).unwrap();
        }
        assert_eq!(store.active_sstable_count(), 2);
        let before_ids = store.active_sst_ids();
        let expected_rows: Vec<(Vec<u8>, Vec<u8>)> = expected
            .iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        assert_eq!(store.scan(b"k:", b"k;").unwrap(), expected_rows);
        assert!(store.block_cache.stats().0 > 0);

        let mut batch = WriteBatch::new();
        for i in 0..50u32 {
            let key = format!("k:{:04}:{:04}", 2, i).into_bytes();
            let value = vec![b'c'; 200];
            batch.put(key.clone(), value.clone());
            expected.insert(key, value);
        }
        store.apply_batch(&batch).unwrap();
        store.checkpoint(&mut env).unwrap();
        let after_ids = store.active_sst_ids();
        assert_ne!(before_ids, after_ids);
        assert_eq!(store.block_cache.stats(), (0, 0));
        let expected_rows: Vec<(Vec<u8>, Vec<u8>)> = expected
            .iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        assert_eq!(store.scan(b"k:", b"k;").unwrap(), expected_rows);
        assert!(store.block_cache.stats().0 > 0);
        drop(store);

        let reopened = LsmStore::open_with_config(&mut env, "cache_compact", config).unwrap();
        assert_eq!(reopened.block_cache.stats(), (0, 0));
        assert_eq!(reopened.scan(b"k:", b"k;").unwrap(), expected_rows);
        assert!(reopened.block_cache.stats().0 > 0);
    }

    #[test]
    fn test_lsm_block_cache_corruption_detected_on_first_read_and_verify_open() {
        let mut env = SimEnv::new(9403, FaultConfig::lossless());
        let config = cache_test_config(16, 64 * 1024);
        let mut store = LsmStore::open_with_config(&mut env, "cache_corrupt", config).unwrap();
        let mut batch = WriteBatch::new();
        for i in 0..40u32 {
            let key = format!("k:{i:04}").into_bytes();
            batch.put(key, vec![b'x'; 200]);
        }
        store.apply_batch(&batch).unwrap();
        store.checkpoint(&mut env).unwrap();

        let path = store.tables[0].path.clone();
        let offset = store.tables[0].blocks[0].offset;
        let len = store.tables[0].blocks[0].len as usize;
        let mut file = env.open_file(&path).unwrap();
        let mut original = vec![0u8; len];
        file.read_exact_at(offset, &mut original).unwrap();
        let mut corrupted = original.clone();
        corrupted[len / 2] ^= 0xff;
        file.write_all_at(offset, &corrupted).unwrap();
        file.sync_all().unwrap();
        drop(file);

        assert!(store.scan(b"k:", b"k;").is_err());
        assert_eq!(store.block_cache.stats(), (0, 0));
        let first_key = store.tables[0].blocks[0].first_key.clone();
        assert!(store.get(&first_key).is_err());
        drop(store);

        let verify_config = LsmConfig {
            verify_blocks_on_open: true,
            ..config
        };
        assert!(LsmStore::open_with_config(&mut env, "cache_corrupt", verify_config).is_err());

        let reopened = LsmStore::open_with_config(&mut env, "cache_corrupt", config).unwrap();
        assert_eq!(reopened.block_cache.stats(), (0, 0));
        assert!(reopened.scan(b"k:", b"k;").is_err());
        drop(reopened);

        let mut file = env.open_file(&path).unwrap();
        file.write_all_at(offset, &original).unwrap();
        file.sync_all().unwrap();
        drop(file);
        let restored = LsmStore::open_with_config(&mut env, "cache_corrupt", config).unwrap();
        assert_eq!(restored.scan(b"k:", b"k;").unwrap().len(), 40);
    }

    #[test]
    fn test_lsm_block_cache_config_disable_and_oversized_blocks() {
        for (case, (blocks, bytes)) in [
            (0usize, 64 * 1024usize),
            (64, 0),
            (64, 8),
        ]
        .into_iter()
        .enumerate()
        {
            let mut env = SimEnv::new(9410 + case as u64, FaultConfig::lossless());
            let prefix = format!("cache_disabled_{case}");
            let config = cache_test_config(blocks, bytes);
            let mut store = LsmStore::open_with_config(&mut env, &prefix, config).unwrap();
            let mut expected = Vec::new();
            let mut batch = WriteBatch::new();
            for i in 0..30u32 {
                let key = format!("k:{i:04}").into_bytes();
                let value = vec![b'v'; 180];
                batch.put(key.clone(), value.clone());
                expected.push((key, value));
            }
            store.apply_batch(&batch).unwrap();
            store.checkpoint(&mut env).unwrap();
            assert_eq!(store.scan(b"k:", b"k;").unwrap(), expected);
            assert_eq!(store.get(b"k:0000").unwrap(), Some(vec![b'v'; 180]));
            let mut visited = Vec::new();
            store
                .scan_visit::<IoError, _>(b"k:", b"k;", |key, value| {
                    visited.push((key.to_vec(), value.to_vec()));
                    Ok(())
                })
                .unwrap();
            assert_eq!(visited, expected);
            assert_eq!(store.block_cache.stats(), (0, 0));
        }
    }
}
