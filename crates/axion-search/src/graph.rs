//! Deterministic HNSW-style graph vector index with incremental upsert/delete.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use axion_hal::crc32c;

use crate::types::{validate_vector, DistanceMetric, Document, Result, SearchError};

const HNSW_STATE_MAGIC: u32 = 0x4158_4847; // "AXHG"
const HNSW_STATE_VERSION: u8 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Quantization {
    None,
    Sq8,
    Binary,
}

impl Quantization {
    pub fn tag(self) -> u8 {
        match self {
            Quantization::None => 0,
            Quantization::Sq8 => 1,
            Quantization::Binary => 2,
        }
    }

    pub fn from_tag(tag: u8) -> Result<Self> {
        match tag {
            0 => Ok(Quantization::None),
            1 => Ok(Quantization::Sq8),
            2 => Ok(Quantization::Binary),
            _ => Err(SearchError::CorruptSnapshot(format!(
                "unknown quantization tag {tag}"
            ))),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct HnswConfig {
    pub m: usize,
    pub ef_construction: usize,
    pub ef_search: usize,
    pub quantization: Quantization,
}

impl Default for HnswConfig {
    fn default() -> Self {
        Self {
            m: 8,
            ef_construction: 64,
            ef_search: 32,
            quantization: Quantization::None,
        }
    }
}

impl HnswConfig {
    pub fn validate(&self) -> Result<()> {
        if self.m == 0 {
            return Err(SearchError::InvalidConfig(
                "HNSW m must be >= 1".to_string(),
            ));
        }
        if self.ef_construction == 0 {
            return Err(SearchError::InvalidConfig(
                "HNSW ef_construction must be >= 1".to_string(),
            ));
        }
        if self.ef_search == 0 {
            return Err(SearchError::InvalidConfig(
                "HNSW ef_search must be >= 1".to_string(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq)]
enum QuantizedVector {
    None,
    Sq8 {
        min: Vec<f32>,
        max: Vec<f32>,
        values: Vec<u8>,
    },
    Binary {
        code: Vec<u64>,
    },
}

impl QuantizedVector {
    fn encode(quantization: Quantization, vector: &[f32]) -> Self {
        match quantization {
            Quantization::None => QuantizedVector::None,
            Quantization::Sq8 => {
                let mut min = vec![f32::INFINITY; vector.len()];
                let mut max = vec![f32::NEG_INFINITY; vector.len()];
                for (d, v) in vector.iter().enumerate() {
                    min[d] = min[d].min(*v);
                    max[d] = max[d].max(*v);
                }
                let values = vector
                    .iter()
                    .enumerate()
                    .map(|(d, v)| {
                        let span = max[d] - min[d];
                        if span <= f32::EPSILON {
                            0
                        } else {
                            (((*v - min[d]) / span) * 255.0).round().clamp(0.0, 255.0) as u8
                        }
                    })
                    .collect();
                QuantizedVector::Sq8 { min, max, values }
            }
            Quantization::Binary => {
                let mut code = vec![0u64; vector.len().div_ceil(64)];
                for (d, v) in vector.iter().enumerate() {
                    if *v >= 0.0 {
                        code[d / 64] |= 1u64 << (d % 64);
                    }
                }
                QuantizedVector::Binary { code }
            }
        }
    }

    fn dequantize(&self, dims: usize) -> Vec<f32> {
        match self {
            QuantizedVector::None => Vec::new(),
            QuantizedVector::Sq8 { min, max, values } => values
                .iter()
                .enumerate()
                .map(|(d, q)| {
                    let span = max[d] - min[d];
                    if span <= f32::EPSILON {
                        min[d]
                    } else {
                        min[d] + span * (*q as f32) / 255.0
                    }
                })
                .collect(),
            QuantizedVector::Binary { code } => (0..dims)
                .map(|d| {
                    if (code[d / 64] & (1u64 << (d % 64))) != 0 {
                        1.0
                    } else {
                        -1.0
                    }
                })
                .collect(),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
struct Node {
    id: String,
    vector: Vec<f32>,
    quantized: QuantizedVector,
    level: usize,
    neighbors: Vec<Vec<usize>>,
    deleted: bool,
}

/// Deterministic graph ANN index. Ties are broken by document id.
#[derive(Debug, Clone, PartialEq)]
pub struct HnswIndex {
    metric: DistanceMetric,
    config: HnswConfig,
    dims: usize,
    nodes: Vec<Node>,
    id_to_idx: BTreeMap<String, usize>,
    entry_point: Option<usize>,
    max_level: usize,
}

impl HnswIndex {
    pub fn build(
        docs: &BTreeMap<String, Document>,
        metric: DistanceMetric,
        config: &HnswConfig,
    ) -> Result<Self> {
        config.validate()?;
        let mut index = Self {
            metric,
            config: config.clone(),
            dims: 0,
            nodes: Vec::new(),
            id_to_idx: BTreeMap::new(),
            entry_point: None,
            max_level: 0,
        };
        for (id, doc) in docs {
            if let Some(vector) = &doc.vector {
                index.upsert(id, vector)?;
            }
        }
        Ok(index)
    }

    pub fn config(&self) -> &HnswConfig {
        &self.config
    }

    pub fn metric(&self) -> DistanceMetric {
        self.metric
    }

    pub fn len(&self) -> usize {
        self.id_to_idx.len()
    }

    pub fn is_empty(&self) -> bool {
        self.id_to_idx.is_empty()
    }

    pub fn dims(&self) -> usize {
        self.dims
    }

    pub fn contains(&self, id: &str) -> bool {
        self.id_to_idx.contains_key(id)
    }

    fn level_for_id(id: &str) -> usize {
        let mut h = 0xcbf2_9ce4_8422_2325u64;
        for b in id.bytes() {
            h ^= b as u64;
            h = h.wrapping_mul(0x0000_0100_0000_01b3);
        }
        if h == 0 {
            return 0;
        }
        (h.trailing_zeros() as usize).min(16)
    }

    fn exact_score(&self, query: &[f32], idx: usize) -> f64 {
        self.metric.score(query, &self.nodes[idx].vector)
    }

    fn approx_score(&self, query: &[f32], idx: usize) -> f64 {
        let node = &self.nodes[idx];
        match &node.quantized {
            QuantizedVector::None => self.metric.score(query, &node.vector),
            quantized => {
                let dequantized = quantized.dequantize(self.dims);
                self.metric.score(query, &dequantized)
            }
        }
    }

    fn cmp_candidate(&self, a: &(usize, f64), b: &(usize, f64)) -> Ordering {
        b.1.total_cmp(&a.1)
            .then_with(|| self.nodes[a.0].id.cmp(&self.nodes[b.0].id))
    }

    pub fn upsert(&mut self, id: &str, vector: &[f32]) -> Result<()> {
        if id.is_empty() {
            return Err(SearchError::InvalidDocument(
                "document id must not be empty".to_string(),
            ));
        }
        validate_vector(vector)?;
        if self.dims != 0 && vector.len() != self.dims {
            return Err(SearchError::InvalidVectorDim {
                expected: self.dims,
                got: vector.len(),
            });
        }
        if let Some(old_idx) = self.id_to_idx.remove(id) {
            self.detach(old_idx);
        }
        if self.id_to_idx.is_empty() {
            self.nodes.clear();
            self.entry_point = None;
            self.max_level = 0;
        }
        if self.dims == 0 {
            self.dims = vector.len();
        }

        let level = Self::level_for_id(id);
        let idx = self.nodes.len();
        let quantized = QuantizedVector::encode(self.config.quantization, vector);
        self.nodes.push(Node {
            id: id.to_string(),
            vector: vector.to_vec(),
            quantized,
            level,
            neighbors: vec![Vec::new(); level + 1],
            deleted: false,
        });
        self.id_to_idx.insert(id.to_string(), idx);

        if self.entry_point.is_none() {
            self.entry_point = Some(idx);
            self.max_level = level;
            return Ok(());
        }

        let old_max = self.max_level;
        let old_entry = self.entry_point.expect("checked above");
        let mut entry = old_entry;
        for layer in ((level + 1)..=old_max).rev() {
            entry = self.greedy_closest(vector, entry, layer);
        }
        let query = vector.to_vec();
        for layer in (0..=level.min(old_max)).rev() {
            let candidates = self.search_layer(&query, entry, self.config.ef_construction, layer, None);
            let max_links = if layer == 0 {
                self.config.m.saturating_mul(2)
            } else {
                self.config.m
            };
            let neighbors: Vec<usize> = candidates
                .into_iter()
                .map(|(i, _)| i)
                .filter(|i| *i != idx && !self.nodes[*i].deleted)
                .take(max_links)
                .collect();
            self.nodes[idx].neighbors[layer] = neighbors.clone();
            for &neighbor in &neighbors {
                self.add_neighbor(neighbor, layer, idx);
            }
            if let Some(first) = neighbors.first() {
                entry = *first;
            }
        }
        if level > old_max {
            self.entry_point = Some(idx);
            self.max_level = level;
        }
        Ok(())
    }

    pub fn delete(&mut self, id: &str) -> bool {
        let Some(idx) = self.id_to_idx.remove(id) else {
            return false;
        };
        self.detach(idx);
        if self.id_to_idx.is_empty() {
            self.nodes.clear();
            self.dims = 0;
            self.entry_point = None;
            self.max_level = 0;
        }
        true
    }

    fn detach(&mut self, idx: usize) {
        if idx < self.nodes.len() {
            self.nodes[idx].deleted = true;
        }
    }

    fn add_neighbor(&mut self, node_idx: usize, layer: usize, new_idx: usize) {
        if node_idx >= self.nodes.len() || layer >= self.nodes[node_idx].neighbors.len() {
            return;
        }
        let mut current = self.nodes[node_idx].neighbors[layer].clone();
        if !current.contains(&new_idx) {
            current.push(new_idx);
        }
        let query_vector = self.nodes[node_idx].vector.clone();
        let mut unique = BTreeSet::new();
        let mut scored: Vec<(usize, f64)> = current
            .into_iter()
            .filter(|i| *i < self.nodes.len() && *i != node_idx)
            .filter(|i| unique.insert(*i))
            .map(|i| (i, self.approx_score(&query_vector, i)))
            .collect();
        scored.sort_by(|a, b| {
            b.1.total_cmp(&a.1)
                .then_with(|| self.nodes[a.0].id.cmp(&self.nodes[b.0].id))
        });
        let max_links = if layer == 0 {
            self.config.m.saturating_mul(2)
        } else {
            self.config.m
        };
        scored.truncate(max_links);
        self.nodes[node_idx].neighbors[layer] = scored.into_iter().map(|(i, _)| i).collect();
    }

    fn greedy_closest(&self, query: &[f32], start: usize, layer: usize) -> usize {
        let mut current = start;
        let mut current_score = self.approx_score(query, current);
        loop {
            let mut best = current;
            let mut best_score = current_score;
            let mut neighbors = self.nodes[current]
                .neighbors
                .get(layer)
                .cloned()
                .unwrap_or_default();
            if layer == 0 {
                if current > 0 {
                    neighbors.push(current - 1);
                }
                if current + 1 < self.nodes.len() {
                    neighbors.push(current + 1);
                }
            }
            for nb in neighbors {
                if nb >= self.nodes.len() {
                    continue;
                }
                if self.nodes[nb].neighbors.len() <= layer {
                    continue;
                }
                let score = self.approx_score(query, nb);
                if score > best_score
                    || (score == best_score && self.nodes[nb].id < self.nodes[best].id)
                {
                    best = nb;
                    best_score = score;
                }
            }
            if best == current {
                break;
            }
            current = best;
            current_score = best_score;
        }
        current
    }

    fn search_layer(
        &self,
        query: &[f32],
        entry: usize,
        ef: usize,
        layer: usize,
        allowed: Option<&BTreeSet<String>>,
    ) -> Vec<(usize, f64)> {
        let ef = ef.max(1);
        if entry >= self.nodes.len() {
            return Vec::new();
        }
        let mut visited = BTreeSet::new();
        let mut frontier: Vec<(usize, f64)> = Vec::new();
        let mut best: Vec<(usize, f64)> = Vec::new();

        let entry_score = self.approx_score(query, entry);
        visited.insert(entry);
        frontier.push((entry, entry_score));
        if !self.nodes[entry].deleted
            && allowed.map_or(true, |set| set.contains(&self.nodes[entry].id))
        {
            best.push((entry, entry_score));
        }

        while !frontier.is_empty() {
            frontier.sort_by(|a, b| self.cmp_candidate(a, b));
            let (current, current_score) = frontier.remove(0);
            if best.len() >= ef {
                let worst = best.last().map(|(_, s)| *s).unwrap_or(f64::NEG_INFINITY);
                if current_score < worst {
                    break;
                }
            }
            let mut neighbors = self.nodes[current]
                .neighbors
                .get(layer)
                .cloned()
                .unwrap_or_default();
            if layer == 0 {
                if current > 0 {
                    neighbors.push(current - 1);
                }
                if current + 1 < self.nodes.len() {
                    neighbors.push(current + 1);
                }
            }
            for nb in neighbors {
                if nb >= self.nodes.len()
                    || self.nodes[nb].neighbors.len() <= layer
                    || !visited.insert(nb)
                {
                    continue;
                }
                let score = self.approx_score(query, nb);
                let worst = best
                    .last()
                    .map(|(_, s)| *s)
                    .unwrap_or(f64::NEG_INFINITY);
                if best.len() < ef || score > worst {
                    frontier.push((nb, score));
                    if !self.nodes[nb].deleted
                        && allowed.map_or(true, |set| set.contains(&self.nodes[nb].id))
                    {
                        best.push((nb, score));
                        best.sort_by(|a, b| self.cmp_candidate(a, b));
                        if best.len() > ef {
                            best.truncate(ef);
                        }
                    }
                }
            }
        }
        best.sort_by(|a, b| self.cmp_candidate(a, b));
        best
    }

    /// Returns `(doc_id, similarity)` sorted by descending similarity then ascending id.
    pub fn search(
        &self,
        query: &[f32],
        top_k: usize,
        allowed: Option<&BTreeSet<String>>,
    ) -> Result<Vec<(String, f64)>> {
        validate_vector(query)?;
        if top_k == 0 || self.id_to_idx.is_empty() {
            return Ok(Vec::new());
        }
        if query.len() != self.dims {
            return Err(SearchError::InvalidVectorDim {
                expected: self.dims,
                got: query.len(),
            });
        }
        let Some(entry) = self.entry_point else {
            return Ok(Vec::new());
        };
        let mut ep = entry;
        for layer in (1..=self.max_level).rev() {
            ep = self.greedy_closest(query, ep, layer);
        }
        let ef = self.config.ef_search.max(top_k);
        let candidates = self.search_layer(query, ep, ef, 0, allowed);
        let mut scored: Vec<(String, f64)> = candidates
            .into_iter()
            .map(|(idx, _)| {
                (
                    self.nodes[idx].id.clone(),
                    self.exact_score(query, idx),
                )
            })
            .collect();
        scored.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        scored.truncate(top_k);
        Ok(scored)
    }

    pub fn encode_state(&self) -> Vec<u8> {
        let mut buf = Vec::new();
        buf.extend_from_slice(&HNSW_STATE_MAGIC.to_le_bytes());
        buf.push(HNSW_STATE_VERSION);
        buf.push(self.metric.tag());
        buf.extend_from_slice(&(self.config.m as u64).to_le_bytes());
        buf.extend_from_slice(&(self.config.ef_construction as u64).to_le_bytes());
        buf.extend_from_slice(&(self.config.ef_search as u64).to_le_bytes());
        buf.push(self.config.quantization.tag());
        buf.extend_from_slice(&(self.dims as u64).to_le_bytes());
        buf.extend_from_slice(&(self.max_level as u64).to_le_bytes());
        match self.entry_point {
            None => {
                buf.push(0);
                buf.extend_from_slice(&u64::MAX.to_le_bytes());
            }
            Some(idx) => {
                buf.push(1);
                buf.extend_from_slice(&(idx as u64).to_le_bytes());
            }
        }
        buf.extend_from_slice(&(self.nodes.len() as u64).to_le_bytes());
        for node in &self.nodes {
            buf.extend_from_slice(&(node.id.len() as u32).to_le_bytes());
            buf.extend_from_slice(node.id.as_bytes());
            buf.extend_from_slice(&(node.level as u64).to_le_bytes());
            buf.push(u8::from(node.deleted));
            buf.extend_from_slice(&(node.vector.len() as u32).to_le_bytes());
            for v in &node.vector {
                buf.extend_from_slice(&v.to_le_bytes());
            }
            buf.extend_from_slice(&(node.neighbors.len() as u32).to_le_bytes());
            for layer in &node.neighbors {
                buf.extend_from_slice(&(layer.len() as u64).to_le_bytes());
                for idx in layer {
                    buf.extend_from_slice(&(*idx as u64).to_le_bytes());
                }
            }
        }
        let crc = crc32c(&buf);
        buf.extend_from_slice(&crc.to_le_bytes());
        buf
    }

    pub fn decode_state(bytes: &[u8]) -> Result<Self> {
        if bytes.len() < 4 {
            return Err(SearchError::CorruptSnapshot(
                "graph state too short for checksum".to_string(),
            ));
        }
        let body = &bytes[..bytes.len() - 4];
        let stored = u32::from_le_bytes(bytes[bytes.len() - 4..].try_into().unwrap());
        if crc32c(body) != stored {
            return Err(SearchError::CorruptSnapshot(
                "graph state CRC32C mismatch".to_string(),
            ));
        }
        let mut r = GraphReader::new(body);
        let magic = r.read_u32()?;
        if magic != HNSW_STATE_MAGIC {
            return Err(SearchError::CorruptSnapshot(
                "invalid graph state magic".to_string(),
            ));
        }
        let version = r.read_u8()?;
        if version != HNSW_STATE_VERSION {
            return Err(SearchError::CorruptSnapshot(format!(
                "unsupported graph state version {version}"
            )));
        }
        let metric = DistanceMetric::from_tag(r.read_u8()?)?;
        let m = r.read_u64()? as usize;
        let ef_construction = r.read_u64()? as usize;
        let ef_search = r.read_u64()? as usize;
        let quantization = Quantization::from_tag(r.read_u8()?)?;
        let config = HnswConfig {
            m,
            ef_construction,
            ef_search,
            quantization,
        };
        config.validate()?;
        let dims = r.read_u64()? as usize;
        let max_level = r.read_u64()? as usize;
        let entry_point = match r.read_u8()? {
            0 => {
                let _ = r.read_u64()?;
                None
            }
            1 => Some(r.read_u64()? as usize),
            tag => {
                return Err(SearchError::CorruptSnapshot(format!(
                    "invalid graph entry tag {tag}"
                )))
            }
        };
        let node_count = r.read_u64()? as usize;
        let mut nodes = Vec::new();
        for _ in 0..node_count {
            let id_len = r.read_u32()? as usize;
            let id_bytes = r.read_exact(id_len)?;
            let id = std::str::from_utf8(id_bytes)
                .map_err(|_| SearchError::CorruptSnapshot("invalid node id UTF-8".to_string()))?
                .to_string();
            let level = r.read_u64()? as usize;
            let deleted = r.read_u8()? != 0;
            let vector_len = r.read_u32()? as usize;
            let mut vector = Vec::with_capacity(vector_len);
            for _ in 0..vector_len {
                vector.push(f32::from_le_bytes(r.read_exact(4)?.try_into().unwrap()));
            }
            validate_vector(&vector)?;
            let layer_count = r.read_u32()? as usize;
            if layer_count != level + 1 {
                return Err(SearchError::CorruptSnapshot(
                    "graph node layer count mismatch".to_string(),
                ));
            }
            let mut neighbors = Vec::with_capacity(layer_count);
            for _ in 0..layer_count {
                let count = r.read_u64()? as usize;
                let mut layer = Vec::with_capacity(count.min(1024));
                for _ in 0..count {
                    let idx = r.read_u64()? as usize;
                    if idx >= node_count {
                        return Err(SearchError::CorruptSnapshot(
                            "graph neighbor index out of bounds".to_string(),
                        ));
                    }
                    layer.push(idx);
                }
                neighbors.push(layer);
            }
            nodes.push(Node {
                id,
                vector,
                quantized: QuantizedVector::None,
                level,
                neighbors,
                deleted,
            });
        }
        if r.pos != body.len() {
            return Err(SearchError::CorruptSnapshot(
                "trailing bytes in graph state".to_string(),
            ));
        }
        let mut id_to_idx = BTreeMap::new();
        let mut live_dims: Option<usize> = None;
        for (idx, node) in nodes.iter().enumerate() {
            if node.deleted {
                continue;
            }
            if id_to_idx.insert(node.id.clone(), idx).is_some() {
                return Err(SearchError::CorruptSnapshot(
                    "duplicate live document id in graph state".to_string(),
                ));
            }
            match live_dims {
                None => live_dims = Some(node.vector.len()),
                Some(expected) if expected != node.vector.len() => {
                    return Err(SearchError::CorruptSnapshot(
                        "inconsistent graph vector dimensions".to_string(),
                    ));
                }
                Some(_) => {}
            }
        }
        if let Some(idx) = entry_point {
            if idx >= nodes.len() {
                return Err(SearchError::CorruptSnapshot(
                    "invalid graph entry point".to_string(),
                ));
            }
        }
        let actual_dims = live_dims.unwrap_or(0);
        if dims != actual_dims {
            return Err(SearchError::CorruptSnapshot(
                "graph dims metadata mismatch".to_string(),
            ));
        }
        let actual_max_level = entry_point.map(|i| nodes[i].level).unwrap_or(0);
        if max_level != actual_max_level {
            return Err(SearchError::CorruptSnapshot(
                "graph max level metadata mismatch".to_string(),
            ));
        }
        for node in &mut nodes {
            node.quantized = QuantizedVector::encode(quantization, &node.vector);
        }
        Ok(Self {
            metric,
            config,
            dims,
            nodes,
            id_to_idx,
            entry_point,
            max_level,
        })
    }
}

struct GraphReader<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> GraphReader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }

    fn read_exact(&mut self, len: usize) -> Result<&'a [u8]> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or_else(|| SearchError::CorruptSnapshot("length overflow".to_string()))?;
        if end > self.bytes.len() {
            return Err(SearchError::CorruptSnapshot(
                "unexpected end of graph state".to_string(),
            ));
        }
        let slice = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    fn read_u8(&mut self) -> Result<u8> {
        Ok(self.read_exact(1)?[0])
    }

    fn read_u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.read_exact(4)?.try_into().unwrap()))
    }

    fn read_u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.read_exact(8)?.try_into().unwrap()))
    }
}

