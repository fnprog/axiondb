//! Search index orchestration: document storage, lazy index rebuilds, and hybrid query fusion.

use std::collections::{BTreeMap, BTreeSet};

use crate::bm25::Bm25Index;
use crate::types::{
    validate_vector, Document, HybridMethod, Result, SearchError, SearchHit, SearchIndexConfig,
    SearchQuery,
};
use crate::vector::VectorIndex;

#[derive(Debug, Clone)]
pub struct SearchIndex {
    config: SearchIndexConfig,
    docs: BTreeMap<String, Document>,
    vector_dims: Option<usize>,
    bm25: Bm25Index,
    vectors: VectorIndex,
    dirty: bool,
}

impl Default for SearchIndex {
    fn default() -> Self {
        Self::new(SearchIndexConfig::default()).expect("default search config is valid")
    }
}

impl SearchIndex {
    pub fn new(config: SearchIndexConfig) -> Result<Self> {
        config.validate()?;
        let empty = BTreeMap::new();
        let bm25 = Bm25Index::build(&empty, config.bm25);
        let vectors = VectorIndex::build(&empty, config.metric, &config.ivf)?;
        Ok(Self {
            config,
            docs: empty,
            vector_dims: None,
            bm25,
            vectors,
            dirty: false,
        })
    }

    pub fn config(&self) -> &SearchIndexConfig {
        &self.config
    }

    pub fn len(&self) -> usize {
        self.docs.len()
    }

    pub fn is_empty(&self) -> bool {
        self.docs.is_empty()
    }

    pub fn documents(&self) -> impl Iterator<Item = (&String, &Document)> {
        self.docs.iter()
    }

    pub fn document(&self, id: &str) -> Option<&Document> {
        self.docs.get(id)
    }

    pub fn vector_dims(&self) -> Option<usize> {
        self.vector_dims
    }

    pub fn upsert(&mut self, doc: Document) -> Result<()> {
        if doc.id.is_empty() {
            return Err(SearchError::InvalidDocument(
                "document id must not be empty".to_string(),
            ));
        }
        if let Some(vector) = &doc.vector {
            validate_vector(vector)?;
            if let Some(expected) = self.vector_dims {
                if expected != vector.len() {
                    return Err(SearchError::InvalidVectorDim {
                        expected,
                        got: vector.len(),
                    });
                }
            }
        }
        let id = doc.id.clone();
        let previous = self.docs.insert(id.clone(), doc);
        if let Some(current) = self.docs.get(&id) {
            if let Some(vector) = &current.vector {
                self.vector_dims = Some(vector.len());
            } else if previous
                .as_ref()
                .is_some_and(|prev| prev.vector.is_some())
                && self.docs.values().all(|d| d.vector.is_none())
            {
                self.vector_dims = None;
            }
        }
        self.dirty = true;
        Ok(())
    }

    pub fn delete(&mut self, id: &str) -> bool {
        let Some(removed) = self.docs.remove(id) else {
            return false;
        };
        self.dirty = true;
        if removed.vector.is_some() && self.docs.values().all(|d| d.vector.is_none()) {
            self.vector_dims = None;
        }
        true
    }

    pub fn rebuild(&mut self) -> Result<()> {
        self.bm25 = Bm25Index::build(&self.docs, self.config.bm25);
        self.vectors = VectorIndex::build(&self.docs, self.config.metric, &self.config.ivf)?;
        self.vector_dims = if self.vectors.is_empty() {
            None
        } else {
            Some(self.vectors.dims())
        };
        self.dirty = false;
        Ok(())
    }

    fn ensure_built(&mut self) -> Result<()> {
        if self.dirty {
            self.rebuild()?;
        }
        Ok(())
    }

    pub fn search(&mut self, query: &SearchQuery) -> Result<Vec<SearchHit>> {
        query.hybrid.validate()?;
        if query.vector.is_none() && query.text.is_none() {
            return Err(SearchError::InvalidQuery(
                "query requires a vector or text".to_string(),
            ));
        }
        if let Some(vector) = &query.vector {
            validate_vector(vector)?;
        }
        self.ensure_built()?;
        if query.limit == 0 || self.docs.is_empty() {
            return Ok(Vec::new());
        }

        let allowed: BTreeSet<String> = match &query.filter {
            Some(filter) => self
                .docs
                .iter()
                .filter(|(_, doc)| filter.matches(doc))
                .map(|(id, _)| id.clone())
                .collect(),
            None => self.docs.keys().cloned().collect(),
        };
        if allowed.is_empty() {
            return Ok(Vec::new());
        }

        match (&query.vector, &query.text) {
            (Some(vector), None) => {
                let results = self.vectors.search(vector, query.limit, Some(&allowed))?;
                Ok(results
                    .into_iter()
                    .map(|(id, score)| SearchHit {
                        id,
                        score,
                        vector_score: Some(score),
                        text_score: None,
                    })
                    .collect())
            }
            (None, Some(text)) => {
                let mut results = self.bm25.search(text, Some(&|id| allowed.contains(id)));
                results.truncate(query.limit);
                Ok(results
                    .into_iter()
                    .map(|(id, score)| SearchHit {
                        id,
                        score,
                        vector_score: None,
                        text_score: Some(score),
                    })
                    .collect())
            }
            (Some(vector), Some(text)) => {
                let fetch = query.limit.max(1);
                let vec_results = self.vectors.search(vector, fetch, Some(&allowed))?;
                let mut text_results =
                    self.bm25.search(text, Some(&|id| allowed.contains(id)));
                text_results.truncate(fetch);
                Ok(fuse(
                    &query.hybrid,
                    vec_results,
                    text_results,
                    query.limit,
                ))
            }
            (None, None) => unreachable!("checked above"),
        }
    }
}

fn fuse(
    method: &HybridMethod,
    vec_results: Vec<(String, f64)>,
    text_results: Vec<(String, f64)>,
    limit: usize,
) -> Vec<SearchHit> {
    let mut candidates: BTreeSet<String> = BTreeSet::new();
    for (id, _) in vec_results.iter().chain(text_results.iter()) {
        candidates.insert(id.clone());
    }

    let mut raw_vec = BTreeMap::new();
    for (rank, (id, score)) in vec_results.iter().enumerate() {
        raw_vec.insert(id.as_str(), (rank + 1, *score));
    }
    let mut raw_text = BTreeMap::new();
    for (rank, (id, score)) in text_results.iter().enumerate() {
        raw_text.insert(id.as_str(), (rank + 1, *score));
    }

    let (vec_norm, text_norm) = match method {
        HybridMethod::Weighted { .. } => (
            normalize_scores(&vec_results),
            normalize_scores(&text_results),
        ),
        HybridMethod::Rrf { .. } => (BTreeMap::new(), BTreeMap::new()),
    };

    let mut hits: Vec<SearchHit> = candidates
        .into_iter()
        .map(|id| {
            let vector_score = raw_vec.get(id.as_str()).map(|(_, score)| *score);
            let text_score = raw_text.get(id.as_str()).map(|(_, score)| *score);
            let score = match method {
                HybridMethod::Rrf { k } => {
                    let mut fused = 0.0;
                    if let Some((rank, _)) = raw_vec.get(id.as_str()) {
                        fused += 1.0 / (k + *rank as f64);
                    }
                    if let Some((rank, _)) = raw_text.get(id.as_str()) {
                        fused += 1.0 / (k + *rank as f64);
                    }
                    fused
                }
                HybridMethod::Weighted {
                    vector_weight,
                    text_weight,
                } => {
                    let v = vec_norm.get(id.as_str()).copied().unwrap_or(0.0);
                    let t = text_norm.get(id.as_str()).copied().unwrap_or(0.0);
                    *vector_weight * v + *text_weight * t
                }
            };
            SearchHit {
                id,
                score,
                vector_score,
                text_score,
            }
        })
        .collect();
    hits.sort_by(|a, b| b.score.total_cmp(&a.score).then_with(|| a.id.cmp(&b.id)));
    hits.truncate(limit);
    hits
}

fn normalize_scores(results: &[(String, f64)]) -> BTreeMap<String, f64> {
    if results.is_empty() {
        return BTreeMap::new();
    }
    let min = results
        .iter()
        .map(|(_, s)| *s)
        .fold(f64::INFINITY, f64::min);
    let max = results
        .iter()
        .map(|(_, s)| *s)
        .fold(f64::NEG_INFINITY, f64::max);
    let span = max - min;
    results
        .iter()
        .map(|(id, score)| {
            let norm = if span.abs() <= f64::EPSILON {
                1.0
            } else {
                (score - min) / span
            };
            (id.clone(), norm)
        })
        .collect()
}
