//! Bounded-memory execution helpers: compact row sets, bloom filters, and an
//! external run-merging sorter backed by the HAL `Environment`.

use axion_hal::{Environment, IoError, IoResult, StorageFile};

/// Sorted, deduplicating set of row ordinals stored compactly.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RowSet {
    values: Vec<u64>,
}

impl RowSet {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn from_iter(iter: impl IntoIterator<Item = u64>) -> Self {
        let mut out: Vec<u64> = iter.into_iter().collect();
        out.sort_unstable();
        out.dedup();
        Self { values: out }
    }

    pub fn len(&self) -> usize {
        self.values.len()
    }

    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    pub fn insert(&mut self, value: u64) -> bool {
        match self.values.binary_search(&value) {
            Ok(_) => false,
            Err(pos) => {
                self.values.insert(pos, value);
                true
            }
        }
    }

    pub fn contains(&self, value: u64) -> bool {
        self.values.binary_search(&value).is_ok()
    }

    pub fn intersect(&self, other: &RowSet) -> RowSet {
        let mut out = Vec::with_capacity(self.values.len().min(other.values.len()));
        let (mut i, mut j) = (0usize, 0usize);
        while i < self.values.len() && j < other.values.len() {
            match self.values[i].cmp(&other.values[j]) {
                std::cmp::Ordering::Less => i += 1,
                std::cmp::Ordering::Greater => j += 1,
                std::cmp::Ordering::Equal => {
                    out.push(self.values[i]);
                    i += 1;
                    j += 1;
                }
            }
        }
        RowSet { values: out }
    }

    pub fn iter(&self) -> impl Iterator<Item = u64> + '_ {
        self.values.iter().copied()
    }
}

/// Deterministic, compact bloom filter used to skip probes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BloomFilter {
    bits: Vec<u8>,
    hash_count: u8,
}

impl BloomFilter {
    pub fn new(expected_items: usize, false_positive_rate: f64) -> Self {
        let n = expected_items.max(1);
        let bits_per_item = (-false_positive_rate.clamp(1e-9, 0.5).ln() / std::f64::consts::LN_2)
            .max(1.0);
        let bit_len = ((n as f64 * bits_per_item).ceil() as usize).max(64);
        let bytes = bit_len.div_ceil(8);
        let k = (bits_per_item * std::f64::consts::LN_2).ceil().clamp(1.0, 8.0) as u8;
        Self {
            bits: vec![0u8; bytes],
            hash_count: k,
        }
    }

    fn hashes(&self, key: &[u8]) -> (u64, u64) {
        let mut h1 = 0xcbf2_9ce4_8422_2325u64;
        for &b in key {
            h1 ^= b as u64;
            h1 = h1.wrapping_mul(0x1000_0000_01b3);
        }
        let mut h2 = 0x8422_2325_cbf2_9ce4u64 ^ (key.len() as u64);
        for &b in key {
            h2 = h2.rotate_left(5) ^ b as u64;
            h2 = h2.wrapping_mul(0x9e37_79b9_7f4a_7c15);
        }
        (h1, h2 | 1)
    }

    pub fn insert(&mut self, key: &[u8]) {
        let (h1, h2) = self.hashes(key);
        let bit_len = (self.bits.len() * 8) as u64;
        for i in 0..self.hash_count as u64 {
            let bit = (h1.wrapping_add(i.wrapping_mul(h2)) % bit_len) as usize;
            self.bits[bit / 8] |= 1u8 << (bit % 8);
        }
    }

    pub fn may_contain(&self, key: &[u8]) -> bool {
        let (h1, h2) = self.hashes(key);
        let bit_len = (self.bits.len() * 8) as u64;
        for i in 0..self.hash_count as u64 {
            let bit = (h1.wrapping_add(i.wrapping_mul(h2)) % bit_len) as usize;
            if self.bits[bit / 8] & (1u8 << (bit % 8)) == 0 {
                return false;
            }
        }
        true
    }
}

fn push_record(buf: &mut Vec<u8>, key: &[u8], value: &[u8]) {
    buf.extend_from_slice(&(key.len() as u32).to_le_bytes());
    buf.extend_from_slice(&(value.len() as u32).to_le_bytes());
    buf.extend_from_slice(key);
    buf.extend_from_slice(value);
}

fn read_record<F: StorageFile>(
    file: &F,
    offset: &mut u64,
    file_len: u64,
) -> IoResult<Option<(Vec<u8>, Vec<u8>)>> {
    if *offset >= file_len {
        return Ok(None);
    }
    let mut header = [0u8; 8];
    file.read_exact_at(*offset, &mut header)?;
    let key_len = u32::from_le_bytes(header[..4].try_into().unwrap()) as usize;
    let val_len = u32::from_le_bytes(header[4..].try_into().unwrap()) as usize;
    let total = 8usize
        .checked_add(key_len)
        .and_then(|v| v.checked_add(val_len))
        .ok_or_else(|| IoError::Other("corrupt sort run record".to_string()))?;
    if *offset + total as u64 > file_len {
        return Err(IoError::Other("truncated sort run record".to_string()));
    }
    let mut key = vec![0u8; key_len];
    file.read_exact_at(*offset + 8, &mut key)?;
    let mut value = vec![0u8; val_len];
    file.read_exact_at(*offset + 8 + key_len as u64, &mut value)?;
    *offset += total as u64;
    Ok(Some((key, value)))
}

/// Streaming external sorter: callers push records incrementally; sorted runs are
/// flushed through `Environment` once `max_items` is reached, keeping only one
/// run buffer in memory. `merge_into` yields sorted records without collecting
/// them, giving bounded working-set memory.
pub struct ExternalSorter {
    prefix: String,
    max_items: usize,
    run_paths: Vec<String>,
    run_lengths: Vec<u64>,
    buffer: Vec<(Vec<u8>, Vec<u8>)>,
}

impl ExternalSorter {
    pub fn new(prefix: impl Into<String>, max_items: usize) -> Self {
        Self {
            prefix: prefix.into(),
            max_items: max_items.max(1),
            run_paths: Vec::new(),
            run_lengths: Vec::new(),
            buffer: Vec::new(),
        }
    }

    pub fn push<E: Environment>(
        &mut self,
        env: &mut E,
        key: Vec<u8>,
        value: Vec<u8>,
    ) -> IoResult<()> {
        self.buffer.push((key, value));
        if self.buffer.len() >= self.max_items {
            self.flush_run(env)?;
        }
        Ok(())
    }

    fn flush_run<E: Environment>(&mut self, env: &mut E) -> IoResult<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }
        self.buffer
            .sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        let run_idx = self.run_paths.len();
        let path = format!("{}.run.{run_idx:06}", self.prefix);
        let mut buf = Vec::new();
        for (k, v) in &self.buffer {
            push_record(&mut buf, k, v);
        }
        let mut file = env.open_file(&path)?;
        file.set_len(0)?;
        file.write_all_at(0, &buf)?;
        let len = file.len()?;
        self.run_paths.push(path);
        self.run_lengths.push(len);
        self.buffer.clear();
        Ok(())
    }

    pub fn run_count(&self) -> usize {
        self.run_paths.len()
    }

    /// Finalizes runs and returns a pull-based streaming merge cursor.
    pub fn finish_merge<E: Environment>(mut self, env: &mut E) -> IoResult<ExternalMergeCursor<E>> {
        self.flush_run(env)?;
        let mut files = Vec::with_capacity(self.run_paths.len());
        let mut cursors = Vec::with_capacity(self.run_paths.len());
        let mut lengths = Vec::with_capacity(self.run_paths.len());
        for path in &self.run_paths {
            let file = env.open_file(path)?;
            let len = file.len()?;
            files.push(file);
            cursors.push(0u64);
            lengths.push(len);
        }
        let mut heap = std::collections::BinaryHeap::with_capacity(files.len());
        for run in 0..files.len() {
            if let Some((key, value)) =
                read_record(&files[run], &mut cursors[run], lengths[run])?
            {
                heap.push(HeapEntry { key, value, run });
            }
        }
        Ok(ExternalMergeCursor {
            files,
            cursors,
            lengths,
            heap,
            paths: self.run_paths,
        })
    }

    /// Streams all sorted `(key, value)` records through `consume`, then removes
    /// temporary run files.
    pub fn merge_into<E: Environment, F: FnMut(Vec<u8>, Vec<u8>) -> IoResult<()>>(
        self,
        env: &mut E,
        mut consume: F,
    ) -> IoResult<()> {
        let mut cursor = self.finish_merge(env)?;
        while let Some((key, value)) = cursor.next(env)? {
            consume(key, value)?;
        }
        cursor.cleanup(env);
        Ok(())
    }
}

#[derive(PartialEq, Eq)]
struct HeapEntry {
    key: Vec<u8>,
    value: Vec<u8>,
    run: usize,
}

impl PartialOrd for HeapEntry {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for HeapEntry {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        other
            .key
            .cmp(&self.key)
            .then_with(|| other.value.cmp(&self.value))
            .then_with(|| other.run.cmp(&self.run))
    }
}

/// Pull-based k-way merge cursor over sorted spill runs; each `next` yields one
/// record while keeping only one head record per run in memory.
pub struct ExternalMergeCursor<E: Environment> {
    files: Vec<E::File>,
    cursors: Vec<u64>,
    lengths: Vec<u64>,
    heap: std::collections::BinaryHeap<HeapEntry>,
    paths: Vec<String>,
}

impl<E: Environment> ExternalMergeCursor<E> {
    pub fn next(&mut self, _env: &mut E) -> IoResult<Option<(Vec<u8>, Vec<u8>)>> {
        let Some(entry) = self.heap.pop() else {
            return Ok(None);
        };
        let run = entry.run;
        let result = (entry.key, entry.value);
        if let Some((key, value)) = read_record(&self.files[run], &mut self.cursors[run], self.lengths[run])? {
            self.heap.push(HeapEntry { key, value, run });
        }
        Ok(Some(result))
    }

    pub fn cleanup(self, env: &mut E) {
        drop(self.files);
        for path in self.paths {
            let _ = env.remove_file(&path);
        }
    }
}

/// Simple byte budget accounting for in-memory operator state.
#[derive(Debug, Clone, Copy)]
pub struct MemoryBudget {
    limit_bytes: usize,
    used_bytes: usize,
}

impl MemoryBudget {
    pub fn new(limit_bytes: usize) -> Self {
        Self {
            limit_bytes,
            used_bytes: 0,
        }
    }

    pub fn limit_bytes(&self) -> usize {
        self.limit_bytes
    }

    pub fn used_bytes(&self) -> usize {
        self.used_bytes
    }

    pub fn try_reserve(&mut self, bytes: usize) -> bool {
        let next = self.used_bytes.saturating_add(bytes);
        if next > self.limit_bytes {
            false
        } else {
            self.used_bytes = next;
            true
        }
    }

    pub fn exceeds(&self, bytes: usize) -> bool {
        self.used_bytes.saturating_add(bytes) > self.limit_bytes
    }

    pub fn release(&mut self, bytes: usize) {
        self.used_bytes = self.used_bytes.saturating_sub(bytes);
    }
}

/// Sorts `(key, value)` byte records deterministically using at most
/// `max_in_memory` records per run and spilling sorted runs through `Environment`.
pub fn external_sort_bytes<E: Environment>(
    env: &mut E,
    prefix: &str,
    max_in_memory: usize,
    mut items: Vec<(Vec<u8>, Vec<u8>)>,
) -> IoResult<Vec<(Vec<u8>, Vec<u8>)>> {
    let limit = max_in_memory.max(1);
    if items.len() <= limit {
        items.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        return Ok(items);
    }
    let mut run_paths = Vec::new();
    let mut remaining = items.as_slice();
    let mut run_idx = 0usize;
    while !remaining.is_empty() {
        let take = remaining.len().min(limit);
        let mut chunk: Vec<(Vec<u8>, Vec<u8>)> = remaining[..take].to_vec();
        chunk.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        let path = format!("{prefix}.run.{run_idx:06}");
        let mut buf = Vec::new();
        for (k, v) in &chunk {
            push_record(&mut buf, k, v);
        }
        let mut file = env.open_file(&path)?;
        file.set_len(0)?;
        file.write_all_at(0, &buf)?;
        run_paths.push(path);
        remaining = &remaining[take..];
        run_idx += 1;
    }
    items.clear();
    drop(items);

    let mut files = Vec::with_capacity(run_paths.len());
    let mut cursors = Vec::with_capacity(run_paths.len());
    let mut lengths = Vec::with_capacity(run_paths.len());
    for path in &run_paths {
        let file = env.open_file(path)?;
        let len = file.len()?;
        files.push(file);
        cursors.push(0u64);
        lengths.push(len);
    }
    let mut heads: Vec<Option<(Vec<u8>, Vec<u8>)>> = Vec::with_capacity(files.len());
    for i in 0..files.len() {
        let head = read_record(&files[i], &mut cursors[i], lengths[i])?;
        heads.push(head);
    }
    let mut out = Vec::new();
    loop {
        let mut best: Option<usize> = None;
        for (i, head) in heads.iter().enumerate() {
            let Some((key, _)) = head else { continue };
            let replace = match best {
                None => true,
                Some(b) => match &heads[b] {
                    Some((bk, _)) => key < bk,
                    None => true,
                },
            };
            if replace {
                best = Some(i);
            }
        }
        let Some(idx) = best else { break };
        let (key, value) = heads[idx].take().unwrap();
        out.push((key, value));
        heads[idx] = read_record(&files[idx], &mut cursors[idx], lengths[idx])?;
    }
    drop(files);
    for path in run_paths {
        let _ = env.remove_file(&path);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axion_hal::{FaultConfig, SimEnv};

    #[test]
    fn rowset_and_bloom_behave() {
        let a = RowSet::from_iter([5, 1, 3, 1, 9]);
        assert_eq!(a.iter().collect::<Vec<_>>(), vec![1, 3, 5, 9]);
        assert!(a.contains(5));
        assert!(!a.contains(2));
        let b = RowSet::from_iter([3, 4, 5]);
        assert_eq!(a.intersect(&b).iter().collect::<Vec<_>>(), vec![3, 5]);

        let mut bloom = BloomFilter::new(128, 0.01);
        for i in 0..100u64 {
            bloom.insert(&i.to_le_bytes());
        }
        for i in 0..100u64 {
            assert!(bloom.may_contain(&i.to_le_bytes()));
        }
        let false_positives = (1000..2000u64)
            .filter(|i| bloom.may_contain(&i.to_le_bytes()))
            .count();
        assert!(false_positives < 100, "bloom false positives: {false_positives}");
    }

    #[test]
    fn external_sorter_spills_merges_and_cleans_up() {
        let mut env = SimEnv::new(99, FaultConfig::lossless());
        let mut items = Vec::new();
        for i in (0..257u32).rev() {
            items.push((i.to_be_bytes().to_vec(), format!("v{i}").into_bytes()));
        }
        let sorted = external_sort_bytes(&mut env, "sorts/external", 16, items).unwrap();
        assert_eq!(sorted.len(), 257);
        for (idx, (key, value)) in sorted.iter().enumerate() {
            assert_eq!(key, &(idx as u32).to_be_bytes());
            assert_eq!(value, format!("v{idx}").as_bytes());
        }
        assert!(
            env.list_files().iter().all(|f| !f.contains("sorts/external.run")),
            "spill runs not cleaned up: {:?}",
            env.list_files()
        );
    }

    #[test]
    fn external_sorter_tiny_runs_match_in_memory() {
        let mut env = SimEnv::new(100, FaultConfig::lossless());
        let items: Vec<_> = (0..40u32)
            .map(|i| ((i % 7).to_be_bytes().to_vec(), vec![i as u8]))
            .collect();
        let sorted = external_sort_bytes(&mut env, "sorts/tiny", 3, items).unwrap();
        for pair in sorted.windows(2) {
            assert!(
                pair[0].0 < pair[1].0 || (pair[0].0 == pair[1].0 && pair[0].1 <= pair[1].1)
            );
        }
    }
}
