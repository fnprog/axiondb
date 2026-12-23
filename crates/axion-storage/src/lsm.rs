//! Disk-spilling LSM storage engine: WAL-backed memtable flushed into checksummed,
//! Bloom-filtered sorted SSTables, with full compaction on checkpoint.

use std::collections::BTreeMap;
use std::ops::Bound;

use axion_hal::{crc32c, Crc32c, Environment, IoError, IoResult, StorageFile};
use axion_wal::Wal;

use crate::{
    encode_batch, encode_delete_into, encode_put_into, parse_single_op, BatchOp, CheckpointStats,
    StorageEngine, WriteBatch, OP_BATCH, OP_DELETE, OP_PUT,
};

const MANIFEST_MAGIC: u32 = 0x4158_4C4D; // "AXLM"
const MANIFEST_VERSION: u32 = 2;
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

fn manifest_path(prefix: &str) -> String {
    format!("{prefix}.manifest")
}

fn manifest_tmp_path(prefix: &str) -> String {
    format!("{prefix}.manifest.tmp")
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
    if version != MANIFEST_VERSION {
        return Err(IoError::InvalidInput(format!(
            "unsupported LSM manifest version {version}, expected {MANIFEST_VERSION}"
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
    let mut pos = MANIFEST_FIXED_SIZE;
    for _ in 0..count {
        let id = u64::from_le_bytes(buf[pos..pos + 8].try_into().unwrap());
        pos += 8;
        if id == 0 || id >= next_sst_id {
            return Err(IoError::InvalidInput(
                "LSM manifest SST id must be in 1..next_sst_id".to_string(),
            ));
        }
        if let Some(prev) = active_ssts.last() {
            if *prev >= id {
                return Err(IoError::InvalidInput(
                    "LSM manifest active SST ids must be strictly increasing".to_string(),
                ));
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

fn read_manifest<E: Environment>(env: &mut E, path: &str) -> IoResult<Manifest> {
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
    decode_manifest(&buf)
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
    manifest: &Manifest,
) -> IoResult<()> {
    let tmp = manifest_tmp_path(prefix);
    let final_path = manifest_path(prefix);
    write_and_sync_file(env, &tmp, &encode_manifest(manifest))?;
    env.rename_file(&tmp, &final_path)?;
    Ok(())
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

#[derive(Debug, Clone)]
struct BlockMeta {
    first_key: Vec<u8>,
    last_key: Vec<u8>,
    offset: u64,
    len: u32,
    crc: u32,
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

    fn read_block(&self, idx: usize) -> IoResult<Vec<(Vec<u8>, Option<Vec<u8>>)>> {
        let meta = self
            .blocks
            .get(idx)
            .ok_or_else(|| IoError::InvalidInput("SST block index out of range".to_string()))?;
        let mut buf = vec![0u8; meta.len as usize];
        self.file.read_exact_at(meta.offset, &mut buf)?;
        if crc32c(&buf) != meta.crc {
            return Err(IoError::InvalidInput(format!(
                "SST block CRC32C mismatch in table {} (block {idx})",
                self.id
            )));
        }
        let mut entries: Vec<(Vec<u8>, Option<Vec<u8>>)> = Vec::new();
        let mut pos = 0usize;
        while pos < buf.len() {
            if pos + 9 > buf.len() {
                return Err(IoError::InvalidInput(format!(
                    "truncated SST entry header in table {}",
                    self.id
                )));
            }
            let kind = buf[pos];
            let key_len = u32::from_le_bytes(buf[pos + 1..pos + 5].try_into().unwrap()) as usize;
            let val_len = u32::from_le_bytes(buf[pos + 5..pos + 9].try_into().unwrap()) as usize;
            pos += 9;
            let key_end = pos
                .checked_add(key_len)
                .ok_or_else(|| IoError::InvalidInput("SST key length overflow".to_string()))?;
            let val_end = key_end
                .checked_add(val_len)
                .ok_or_else(|| IoError::InvalidInput("SST value length overflow".to_string()))?;
            if val_end > buf.len() {
                return Err(IoError::InvalidInput(format!(
                    "truncated SST entry body in table {}",
                    self.id
                )));
            }
            let key = buf[pos..key_end].to_vec();
            let value = match kind {
                SST_ENTRY_PUT => Some(buf[key_end..val_end].to_vec()),
                SST_ENTRY_TOMBSTONE => {
                    if val_len != 0 {
                        return Err(IoError::InvalidInput(format!(
                            "tombstone entry has non-empty value in table {}",
                            self.id
                        )));
                    }
                    None
                }
                other => {
                    return Err(IoError::InvalidInput(format!(
                        "unknown SST entry kind {other} in table {}",
                        self.id
                    )))
                }
            };
            pos = val_end;
            if let Some((prev_key, _)) = entries.last() {
                if key <= *prev_key {
                    return Err(IoError::InvalidInput(format!(
                        "unsorted SST entries in table {}",
                        self.id
                    )));
                }
            }
            entries.push((key, value));
        }
        Ok(entries)
    }

    /// Returns `None` when the key is absent from this table, or `Some(option)` where
    /// `option` is `None` for a tombstone and `Some(value)` for a live value.
    fn get_entry(&self, key: &[u8]) -> IoResult<Option<Option<Vec<u8>>>> {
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
        let entries = self.read_block(idx - 1)?;
        match entries.binary_search_by(|(k, _)| k.as_slice().cmp(key)) {
            Ok(pos) => Ok(Some(entries[pos].1.clone())),
            Err(_) => Ok(None),
        }
    }

    fn scan_range(
        &self,
        start: &[u8],
        end: &[u8],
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
            for (key, value) in self.read_block(idx)? {
                if key.as_slice() >= start && key.as_slice() < end {
                    out.push((key, value));
                }
            }
        }
        Ok(out)
    }
}

struct SstWriter<F: StorageFile> {
    file: F,
    offset: u64,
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
            block_buf: Vec::with_capacity(BLOCK_TARGET_BYTES),
            block_first: None,
            block_last: None,
            blocks: Vec::new(),
            bloom: bloom_new(upper_entries)?,
            entry_count: 0,
        })
    }

    fn flush_block(&mut self) -> IoResult<()> {
        if self.block_buf.is_empty() {
            return Ok(());
        }
        let len = u32::try_from(self.block_buf.len())
            .map_err(|_| IoError::InvalidInput("SST block too large".to_string()))?;
        let crc = crc32c(&self.block_buf);
        self.file.write_all_at(self.offset, &self.block_buf)?;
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
            offset: self.offset,
            len,
            crc,
        });
        self.offset += len as u64;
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
        }
        if let Some(previous) = &self.block_last {
            assert!(
                previous.as_slice() < key,
                "SST writer keys must be strictly increasing"
            );
        }
        self.block_last = Some(key.to_vec());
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

    fn finish(mut self) -> IoResult<u64> {
        self.flush_block()?;
        let bloom_offset = self.offset;
        let bloom_len = self.bloom.len() as u64;
        self.file.write_all_at(self.offset, &self.bloom)?;
        self.offset += bloom_len;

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
        self.file.write_all_at(self.offset, &index)?;
        self.offset += index_len;

        let block_count = u32::try_from(self.blocks.len())
            .map_err(|_| IoError::InvalidInput("too many SST blocks".to_string()))?;
        let mut meta_hasher = Crc32c::new();
        meta_hasher.update(&self.bloom);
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
        self.file.write_all_at(self.offset, &footer)?;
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
    memtable: &BTreeMap<Vec<u8>, Option<Vec<u8>>>,
) -> IoResult<(SstTable<E>, u64)> {
    let tmp = sst_tmp_path(prefix, id);
    let final_path = sst_path(prefix, id);
    let file = env.open_file(&tmp)?;
    let upper_entries = memtable.len() as u64;
    let mut writer = SstWriter::new(file, upper_entries)?;
    for (key, value) in memtable {
        writer.add_entry(key, value.as_deref())?;
    }
    let written = writer.finish()?;
    assert!(written <= upper_entries);
    env.rename_file(&tmp, &final_path)?;
    let table = SstTable::load(env, id, final_path)?;
    Ok((table, written))
}

fn compact_sstables<E: Environment>(
    env: &mut E,
    prefix: &str,
    id: u64,
    tables: &[&SstTable<E>],
) -> IoResult<(Option<SstTable<E>>, u64)> {
    let tmp = sst_tmp_path(prefix, id);
    let final_path = sst_path(prefix, id);
    let file = env.open_file(&tmp)?;
    let upper_entries: u64 = tables.iter().map(|t| t.entry_count).sum();
    let mut writer = SstWriter::new(file, upper_entries)?;

    let mut iters: Vec<SstIter<'_, E>> = tables.iter().copied().map(SstIter::new).collect();
    let mut current: Vec<Option<(Vec<u8>, Option<Vec<u8>>)>> = Vec::with_capacity(iters.len());
    for iter in &mut iters {
        current.push(iter.next_entry()?);
    }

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
        if let Some(value) = newest_value.flatten() {
            writer.add_entry(&min_key, Some(&value))?;
            written += 1;
        }
    }

    let total_entries = writer.finish()?;
    assert!(total_entries <= upper_entries);
    assert_eq!(total_entries, written);
    if written == 0 {
        let _ = env.remove_file(&tmp);
        return Ok((None, 0));
    }
    env.rename_file(&tmp, &final_path)?;
    let table = SstTable::load(env, id, final_path)?;
    Ok((Some(table), written))
}

#[derive(Debug, Default)]
struct StoreTxn {
    ops: Vec<BatchOp>,
    overlay: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    savepoints: Vec<(String, usize)>,
}

fn txn_apply_op(txn: &mut StoreTxn, op: BatchOp) {
    match &op {
        BatchOp::Put { key, value } => {
            txn.overlay.insert(key.clone(), Some(value.clone()));
        }
        BatchOp::Delete { key } => {
            txn.overlay.insert(key.clone(), None);
        }
    }
    txn.ops.push(op);
}

fn rebuild_txn_overlay(txn: &mut StoreTxn) {
    txn.overlay.clear();
    for op in &txn.ops {
        match op {
            BatchOp::Put { key, value } => {
                txn.overlay.insert(key.clone(), Some(value.clone()));
            }
            BatchOp::Delete { key } => {
                txn.overlay.insert(key.clone(), None);
            }
        }
    }
}

pub struct LsmStore<E: Environment> {
    prefix: String,
    checkpoint_lsn: u64,
    wal_generation: u64,
    next_sst_id: u64,
    compaction_threshold: usize,
    auto_flush_threshold_bytes: Option<usize>,
    memtable_bytes: usize,
    memtable: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    tables: Vec<SstTable<E>>, // oldest -> newest
    wal: Option<Wal<E>>,
    txn: Option<StoreTxn>,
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
        OP_PUT | OP_DELETE => {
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

fn entry_bytes(key: &[u8], value: &Option<Vec<u8>>) -> usize {
    key.len() + value.as_ref().map_or(0, |v| v.len())
}

fn memtable_set(
    memtable: &mut BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    memtable_bytes: &mut usize,
    key: Vec<u8>,
    value: Option<Vec<u8>>,
) {
    if let Some(previous) = memtable.get(&key) {
        *memtable_bytes = memtable_bytes.saturating_sub(entry_bytes(&key, previous));
    }
    *memtable_bytes = memtable_bytes.saturating_add(entry_bytes(&key, &value));
    memtable.insert(key, value);
}

fn apply_op(memtable: &mut BTreeMap<Vec<u8>, Option<Vec<u8>>>, memtable_bytes: &mut usize, op: BatchOp) {
    match op {
        BatchOp::Put { key, value } => {
            memtable_set(memtable, memtable_bytes, key, Some(value));
        }
        BatchOp::Delete { key } => {
            memtable_set(memtable, memtable_bytes, key, None);
        }
    }
}

impl<E: Environment> LsmStore<E> {
    pub fn open(env: &mut E, prefix: &str) -> IoResult<Self> {
        Self::open_with_compaction_threshold(env, prefix, DEFAULT_COMPACTION_THRESHOLD)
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

        let mut tables = Vec::with_capacity(manifest.active_ssts.len());
        for id in &manifest.active_ssts {
            tables.push(SstTable::load(env, *id, sst_path(prefix, *id))?);
        }

        let active_paths: std::collections::BTreeSet<String> = tables
            .iter()
            .map(|t| t.path.clone())
            .collect();
        let sst_prefix = format!("{prefix}.sst.");
        for path in env.list_files() {
            if path.starts_with(&sst_prefix) && !active_paths.contains(&path) {
                let _ = env.remove_file(&path);
            }
        }

        let w_path = wal_segment_path(prefix, manifest.wal_generation);
        let start_lsn = manifest
            .checkpoint_lsn
            .checked_add(1)
            .ok_or_else(|| IoError::InvalidInput("LSM checkpoint_lsn overflow".to_string()))?;
        let (wal, records, _stats) = Wal::open_from(env, &w_path, start_lsn)?;
        let mut memtable = BTreeMap::new();
        let mut replay_bytes = 0usize;
        for rec in records {
            for op in decode_wal_payload(&rec.payload)? {
                apply_op(&mut memtable, &mut replay_bytes, op);
            }
        }

        Ok(Self {
            prefix: prefix.to_string(),
            checkpoint_lsn: manifest.checkpoint_lsn,
            wal_generation: manifest.wal_generation,
            next_sst_id: manifest.next_sst_id,
            compaction_threshold,
            auto_flush_threshold_bytes: None,
            memtable_bytes: memtable.iter().map(|(k, v)| entry_bytes(k, v)).sum(),
            memtable,
            tables,
            wal: Some(wal),
            txn: None,
        })
    }

    /// Starts buffering writes in memory until commit or rollback.
    pub fn begin_transaction(&mut self) -> IoResult<()> {
        if self.txn.is_none() {
            self.txn = Some(StoreTxn::default());
        }
        Ok(())
    }

    pub fn transaction_active(&self) -> bool {
        self.txn.is_some()
    }

    /// Atomically applies all buffered writes as one WAL batch frame.
    pub fn commit_transaction(&mut self) -> IoResult<()> {
        let Some(txn) = self.txn.take() else {
            return Ok(());
        };
        if txn.overlay.is_empty() {
            return Ok(());
        }
        let mut batch = WriteBatch::new();
        for (key, value) in &txn.overlay {
            match value {
                Some(value) => batch.put(key.clone(), value.clone()),
                None => batch.delete(key.clone()),
            }
        }
        if let Err(err) = <Self as StorageEngine>::apply_batch(self, &batch) {
            self.txn = Some(txn);
            return Err(err);
        }
        Ok(())
    }

    /// Discards all buffered writes and savepoints.
    pub fn rollback_transaction(&mut self) {
        self.txn = None;
    }

    pub fn create_savepoint(&mut self, name: &str) -> bool {
        let Some(txn) = self.txn.as_mut() else {
            return false;
        };
        txn.savepoints.push((name.to_string(), txn.ops.len()));
        true
    }

    /// Rolls back to the most recent savepoint with `name`, keeping that savepoint active.
    pub fn rollback_to_savepoint(&mut self, name: &str) -> bool {
        let Some(txn) = self.txn.as_mut() else {
            return false;
        };
        let Some(pos) = txn
            .savepoints
            .iter()
            .rposition(|(savepoint, _)| savepoint == name)
        else {
            return false;
        };
        let op_len = txn.savepoints[pos].1;
        txn.ops.truncate(op_len);
        txn.savepoints.truncate(pos + 1);
        rebuild_txn_overlay(txn);
        true
    }

    /// Releases the most recent `name` savepoint and every savepoint created after it.
    pub fn release_savepoint(&mut self, name: &str) -> bool {
        let Some(txn) = self.txn.as_mut() else {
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

    fn wal_ref(&self) -> &Wal<E> {
        self.wal.as_ref().expect("LsmStore WAL handle missing")
    }

    fn wal_mut(&mut self) -> &mut Wal<E> {
        self.wal.as_mut().expect("LsmStore WAL handle missing")
    }

    pub fn checkpoint_lsn(&self) -> u64 {
        self.checkpoint_lsn
    }

    pub fn wal_generation(&self) -> u64 {
        self.wal_generation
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

    /// Flushes the memtable into a new SSTable, rotates the WAL, and compacts all active
    /// SSTables into one when their count exceeds the configured threshold.
    pub fn checkpoint(&mut self, env: &mut E) -> IoResult<CheckpointStats> {
        self.wal_mut().sync()?;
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

        let mut next_sst_id = self.next_sst_id;
        assert!(next_sst_id >= 1);
        let mut active_ids: Vec<u64> = self.tables.iter().map(|table| table.id).collect();
        let mut created_paths: Vec<String> = Vec::new();
        let mut entries_written = 0usize;

        let mut new_flushed_table: Option<SstTable<E>> = None;
        if !self.memtable.is_empty() {
            let id = next_sst_id;
            next_sst_id = next_sst_id
                .checked_add(1)
                .ok_or_else(|| IoError::InvalidInput("LSM sst id overflow".to_string()))?;
            let (table, written) = write_flush_sst(env, &self.prefix, id, &self.memtable)?;
            created_paths.push(table.path.clone());
            active_ids.push(id);
            new_flushed_table = Some(table);
            entries_written = written as usize;
        }

        let should_compact = active_ids.len() > self.compaction_threshold;
        let mut compacted_table: Option<Option<SstTable<E>>> = None;
        if should_compact {
            let id = next_sst_id;
            next_sst_id = next_sst_id
                .checked_add(1)
                .ok_or_else(|| IoError::InvalidInput("LSM sst id overflow".to_string()))?;
            let mut refs: Vec<&SstTable<E>> = self.tables.iter().collect();
            if let Some(table) = &new_flushed_table {
                refs.push(table);
            }
            let (table_opt, written) = compact_sstables(env, &self.prefix, id, &refs)?;
            if let Some(table) = &table_opt {
                created_paths.push(table.path.clone());
                active_ids = vec![table.id];
            } else {
                active_ids = Vec::new();
            }
            entries_written = written as usize;
            compacted_table = Some(table_opt);
        }

        let manifest = Manifest {
            wal_generation: new_gen,
            checkpoint_lsn: ckpt_lsn,
            active_ssts: active_ids,
            next_sst_id,
        };
        write_manifest_atomic(env, &self.prefix, &manifest)?;

        let new_wal_path = wal_segment_path(&self.prefix, new_gen);
        let (new_wal, existing, _) = Wal::open_from(env, &new_wal_path, ckpt_lsn + 1)?;
        debug_assert!(existing.is_empty());

        let old_gen = self.wal_generation;
        let old_paths: Vec<String> = self.tables.iter().map(|t| t.path.clone()).collect();

        self.wal = Some(new_wal);
        self.wal_generation = new_gen;
        self.checkpoint_lsn = ckpt_lsn;
        self.next_sst_id = next_sst_id;
        if let Some(table_opt) = compacted_table {
            self.tables = table_opt.into_iter().collect();
        } else if let Some(table) = new_flushed_table {
            self.tables.push(table);
        }
        self.memtable.clear();
        self.memtable_bytes = 0;

        let active_paths: std::collections::BTreeSet<String> = self
            .tables
            .iter()
            .map(|table| table.path.clone())
            .collect();
        for path in old_paths.into_iter().chain(created_paths) {
            if !active_paths.contains(&path) {
                let _ = env.remove_file(&path);
            }
        }
        let _ = env.remove_file(&wal_segment_path(&self.prefix, old_gen));

        Ok(CheckpointStats {
            checkpoint_lsn: ckpt_lsn,
            wal_generation: new_gen,
            entries_written,
        })
    }
}

impl<E: Environment> StorageEngine for LsmStore<E> {
    fn get(&self, key: &[u8]) -> IoResult<Option<Vec<u8>>> {
        if let Some(txn) = &self.txn {
            if let Some(value) = txn.overlay.get(key) {
                return Ok(value.clone());
            }
        }
        if let Some(value) = self.memtable.get(key) {
            return Ok(value.clone());
        }
        for table in self.tables.iter().rev() {
            if let Some(entry) = table.get_entry(key)? {
                return Ok(entry);
            }
        }
        Ok(None)
    }

    fn put(&mut self, key: &[u8], value: &[u8]) -> IoResult<()> {
        if let Some(txn) = self.txn.as_mut() {
            txn_apply_op(
                txn,
                BatchOp::Put {
                    key: key.to_vec(),
                    value: value.to_vec(),
                },
            );
            return Ok(());
        }
        let mut frame = Vec::with_capacity(9 + key.len() + value.len());
        encode_put_into(&mut frame, key, value)?;
        self.wal_mut().append(&frame)?;
        memtable_set(
            &mut self.memtable,
            &mut self.memtable_bytes,
            key.to_vec(),
            Some(value.to_vec()),
        );
        Ok(())
    }

    fn delete(&mut self, key: &[u8]) -> IoResult<()> {
        if let Some(txn) = self.txn.as_mut() {
            txn_apply_op(
                txn,
                BatchOp::Delete {
                    key: key.to_vec(),
                },
            );
            return Ok(());
        }
        let mut frame = Vec::with_capacity(5 + key.len());
        encode_delete_into(&mut frame, key)?;
        self.wal_mut().append(&frame)?;
        memtable_set(
            &mut self.memtable,
            &mut self.memtable_bytes,
            key.to_vec(),
            None,
        );
        Ok(())
    }

    fn apply_batch(&mut self, batch: &WriteBatch) -> IoResult<()> {
        if batch.is_empty() {
            return Ok(());
        }
        if let Some(txn) = self.txn.as_mut() {
            for op in batch.ops() {
                txn_apply_op(txn, op.clone());
            }
            return Ok(());
        }
        let frame = encode_batch(batch)?;
        self.wal_mut().append(&frame)?;
        for op in batch.ops() {
            match op {
                BatchOp::Put { key, value } => {
                    memtable_set(
                        &mut self.memtable,
                        &mut self.memtable_bytes,
                        key.clone(),
                        Some(value.clone()),
                    );
                }
                BatchOp::Delete { key } => {
                    memtable_set(
                        &mut self.memtable,
                        &mut self.memtable_bytes,
                        key.clone(),
                        None,
                    );
                }
            }
        }
        Ok(())
    }

    fn scan(&self, start: &[u8], end: &[u8]) -> IoResult<Vec<(Vec<u8>, Vec<u8>)>> {
        if start >= end {
            return Ok(Vec::new());
        }
        let mut merged: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
        for table in &self.tables {
            for (key, value) in table.scan_range(start, end)? {
                merged.insert(key, value);
            }
        }
        for (key, value) in self
            .memtable
            .range::<[u8], _>((Bound::Included(start), Bound::Excluded(end)))
        {
            merged.insert(key.clone(), value.clone());
        }
        if let Some(txn) = &self.txn {
            for (key, value) in txn
                .overlay
                .range::<[u8], _>((Bound::Included(start), Bound::Excluded(end)))
            {
                merged.insert(key.clone(), value.clone());
            }
        }
        Ok(merged
            .into_iter()
            .filter_map(|(k, v)| v.map(|v| (k, v)))
            .collect())
    }

    fn flush(&mut self) -> IoResult<()> {
        self.wal_mut().sync()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axion_hal::{DeterministicRng, FaultConfig, SimEnv};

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
    fn test_lsm_sst_decoder_fuzz_never_panics() {
        let mut env = SimEnv::new(9300, FaultConfig::lossless());
        let mut memtable = BTreeMap::new();
        for i in 0..60u32 {
            memtable.insert(
                format!("k:{i:03}").into_bytes(),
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
}
