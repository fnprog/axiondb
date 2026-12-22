//! Exact and centroid/IVF vector index with binary residual prefiltering.

use std::collections::{BTreeMap, BTreeSet};

use crate::types::{
    validate_vector, DistanceMetric, Document, IvfConfig, Result, SearchError,
};

#[derive(Debug, Clone, PartialEq)]
struct IvfData {
    centroids: Vec<Vec<f32>>,
    postings: Vec<Vec<usize>>,
    codes: Vec<Vec<u64>>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct VectorIndex {
    metric: DistanceMetric,
    dims: usize,
    ids: Vec<String>,
    vectors: Vec<Vec<f32>>,
    id_to_idx: BTreeMap<String, usize>,
    nprobe: usize,
    rerank: Option<usize>,
    ivf: Option<IvfData>,
}

impl VectorIndex {
    pub fn build(
        docs: &BTreeMap<String, Document>,
        metric: DistanceMetric,
        config: &IvfConfig,
    ) -> Result<Self> {
        let mut dims: Option<usize> = None;
        let mut ids = Vec::new();
        let mut vectors = Vec::new();
        for (id, doc) in docs {
            let Some(vector) = &doc.vector else {
                continue;
            };
            validate_vector(vector)?;
            match dims {
                None => dims = Some(vector.len()),
                Some(expected) if expected != vector.len() => {
                    return Err(SearchError::InvalidVectorDim {
                        expected,
                        got: vector.len(),
                    });
                }
                Some(_) => {}
            }
            ids.push(id.clone());
            vectors.push(vector.clone());
        }

        let dims = dims.unwrap_or(0);
        let id_to_idx = ids
            .iter()
            .enumerate()
            .map(|(i, id)| (id.clone(), i))
            .collect();
        let ivf = if ids.is_empty() {
            None
        } else if let Some(requested) = config.clusters {
            let auto = ((ids.len() as f64).sqrt().ceil() as usize).max(1);
            let k = if requested == 0 { auto } else { requested }.min(ids.len());
            Some(build_ivf(&vectors, metric, k))
        } else {
            None
        };

        Ok(Self {
            metric,
            dims,
            ids,
            vectors,
            id_to_idx,
            nprobe: config.nprobe,
            rerank: config.rerank,
            ivf,
        })
    }

    pub fn len(&self) -> usize {
        self.ids.len()
    }

    pub fn is_empty(&self) -> bool {
        self.ids.is_empty()
    }

    pub fn dims(&self) -> usize {
        self.dims
    }

    /// Returns `(doc_id, similarity)` sorted by descending score then ascending id.
    pub fn search(
        &self,
        query: &[f32],
        top_k: usize,
        allowed: Option<&BTreeSet<String>>,
    ) -> Result<Vec<(String, f64)>> {
        validate_vector(query)?;
        if top_k == 0 || self.ids.is_empty() {
            return Ok(Vec::new());
        }
        if query.len() != self.dims {
            return Err(SearchError::InvalidVectorDim {
                expected: self.dims,
                got: query.len(),
            });
        }

        let allow = |idx: usize| {
            allowed.map_or(true, |set| set.contains(&self.ids[idx]))
        };

        match &self.ivf {
            None => Ok(self.exact_scores(query, top_k, &allow)),
            Some(ivf) => {
                let cluster_count = ivf.centroids.len();
                let mut centers: Vec<(usize, f64)> = ivf
                    .centroids
                    .iter()
                    .enumerate()
                    .map(|(i, centroid)| (i, self.metric.score(query, centroid)))
                    .collect();
                centers.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
                let probes = self.nprobe.max(1).min(cluster_count);
                let full_probe = probes == cluster_count;

                let mut candidates: Vec<(usize, usize)> = Vec::new();
                // (doc_idx, binary agreement with the probed centroid)
                for &(centroid_idx, _) in centers.iter().take(probes) {
                    let query_code = residual_code(query, &ivf.centroids[centroid_idx]);
                    for &doc_idx in &ivf.postings[centroid_idx] {
                        if !allow(doc_idx) {
                            continue;
                        }
                        let agreement = self.dims - hamming(&query_code, &ivf.codes[doc_idx]);
                        candidates.push((doc_idx, agreement));
                    }
                }

                if candidates.is_empty() {
                    return Ok(Vec::new());
                }

                if !full_probe {
                    candidates.sort_by(|a, b| {
                        b.1.cmp(&a.1).then_with(|| self.ids[a.0].cmp(&self.ids[b.0]))
                    });
                    let rerank = self
                        .rerank
                        .unwrap_or_else(|| (top_k.saturating_mul(8)).max(64));
                    candidates.truncate(rerank.min(candidates.len()));
                }

                let mut scored: Vec<(String, f64)> = candidates
                    .into_iter()
                    .map(|(doc_idx, _)| {
                        (
                            self.ids[doc_idx].clone(),
                            self.metric.score(query, &self.vectors[doc_idx]),
                        )
                    })
                    .collect();
                scored.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
                scored.truncate(top_k);
                Ok(scored)
            }
        }
    }

    fn exact_scores(
        &self,
        query: &[f32],
        top_k: usize,
        allow: &dyn Fn(usize) -> bool,
    ) -> Vec<(String, f64)> {
        let mut scored: Vec<(String, f64)> = self
            .vectors
            .iter()
            .enumerate()
            .filter(|(idx, _)| allow(*idx))
            .map(|(idx, vector)| {
                (
                    self.ids[idx].clone(),
                    self.metric.score(query, vector),
                )
            })
            .collect();
        scored.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        scored.truncate(top_k);
        scored
    }

    pub fn contains(&self, id: &str) -> bool {
        self.id_to_idx.contains_key(id)
    }
}

fn build_ivf(vectors: &[Vec<f32>], metric: DistanceMetric, k: usize) -> IvfData {
    let n = vectors.len();
    let dims = vectors[0].len();
    let mut centroids: Vec<Vec<f32>> = (0..k)
        .map(|c| {
            if k == n {
                vectors[c].clone()
            } else {
                vectors[(c * n) / k].clone()
            }
        })
        .collect();

    let mut previous = vec![usize::MAX; n];
    for _ in 0..25 {
        let new_assignments = assign_vectors(vectors, &centroids, metric);
        let mut sums = vec![vec![0.0f64; dims]; k];
        let mut counts = vec![0usize; k];
        for (idx, vector) in vectors.iter().enumerate() {
            let c = new_assignments[idx];
            counts[c] += 1;
            for d in 0..dims {
                sums[c][d] += vector[d] as f64;
            }
        }
        for c in 0..k {
            if counts[c] > 0 {
                for d in 0..dims {
                    centroids[c][d] = (sums[c][d] / counts[c] as f64) as f32;
                }
            }
        }
        if new_assignments == previous {
            break;
        }
        previous = new_assignments;
    }

    let assignments = assign_vectors(vectors, &centroids, metric);
    let mut postings = vec![Vec::new(); k];
    let mut codes = vec![Vec::new(); n];
    for (idx, vector) in vectors.iter().enumerate() {
        let c = assignments[idx];
        postings[c].push(idx);
        codes[idx] = residual_code(vector, &centroids[c]);
    }

    IvfData {
        centroids,
        postings,
        codes,
    }
}

fn assign_vectors(
    vectors: &[Vec<f32>],
    centroids: &[Vec<f32>],
    metric: DistanceMetric,
) -> Vec<usize> {
    vectors
        .iter()
        .map(|vector| {
            let mut best = 0usize;
            let mut best_score = metric.score(vector, &centroids[0]);
            for (c, centroid) in centroids.iter().enumerate().skip(1) {
                let score = metric.score(vector, centroid);
                if score > best_score {
                    best = c;
                    best_score = score;
                }
            }
            best
        })
        .collect()
}

fn residual_code(vector: &[f32], centroid: &[f32]) -> Vec<u64> {
    let dims = vector.len();
    let mut code = vec![0u64; dims.div_ceil(64)];
    for (d, (v, c)) in vector.iter().zip(centroid.iter()).enumerate() {
        if *v - *c >= 0.0 {
            code[d / 64] |= 1u64 << (d % 64);
        }
    }
    code
}

fn hamming(a: &[u64], b: &[u64]) -> usize {
    a.iter()
        .zip(b.iter())
        .map(|(x, y)| (x ^ y).count_ones() as usize)
        .sum()
}
