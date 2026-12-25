//! Search index orchestration: document storage, lazy index rebuilds, and hybrid query fusion.

use std::collections::{BTreeMap, BTreeSet};

use axion_schema::{cmp_value, Value};

use crate::bm25::{Bm25Index, TextQuery};
use crate::filter_index::{BitmapFilterIndex, Bitset};
use crate::graph::{HnswConfig, HnswIndex};
use crate::regex::Regex;
use crate::types::{
    validate_vector, Document, FacetBucket, FacetRequest, FacetResult, Filter, HybridMethod,
    QueryPlan, QueryStrategy, RegexQuery, Result, SearchError, SearchHit, SearchIndexConfig,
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
    filters: BitmapFilterIndex,
    hnsw_config: Option<HnswConfig>,
    graph: Option<HnswIndex>,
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
            filters: BitmapFilterIndex::default(),
            hnsw_config: None,
            graph: None,
            dirty: false,
        })
    }

    /// Create an index whose vector queries use the graph ANN index instead of flat/IVF search.
    pub fn with_hnsw(config: SearchIndexConfig, hnsw: HnswConfig) -> Result<Self> {
        config.validate()?;
        hnsw.validate()?;
        let mut index = Self::new(config)?;
        index.hnsw_config = Some(hnsw);
        index.rebuild()?;
        Ok(index)
    }

    pub fn with_hnsw_config(config: SearchIndexConfig, hnsw: HnswConfig) -> Result<Self> {
        Self::with_hnsw(config, hnsw)
    }

    pub fn config(&self) -> &SearchIndexConfig {
        &self.config
    }

    pub fn hnsw_config(&self) -> Option<&HnswConfig> {
        self.hnsw_config.as_ref()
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
        self.filters = BitmapFilterIndex::build(&self.docs);
        self.graph = match &self.hnsw_config {
            Some(config) => Some(HnswIndex::build(
                &self.docs,
                self.config.metric,
                config,
            )?),
            None => None,
        };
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

    pub fn filter_index(&mut self) -> Result<&BitmapFilterIndex> {
        self.ensure_built()?;
        Ok(&self.filters)
    }

    fn validate_query(query: &SearchQuery) -> Result<()> {
        query.hybrid.validate()?;
        if let Some(filter) = &query.filter {
            filter.validate()?;
        }
        if query.vector.is_none() && query.text.is_none() {
            return Err(SearchError::InvalidQuery(
                "query requires a vector or text".to_string(),
            ));
        }
        if let Some(vector) = &query.vector {
            validate_vector(vector)?;
        }
        Ok(())
    }

    /// Inspect the filter/search execution plan without running the query.
    pub fn explain_query(&mut self, query: &SearchQuery) -> Result<QueryPlan> {
        Self::validate_query(query)?;
        self.ensure_built()?;
        let filter_matches = match &query.filter {
            Some(filter) => self.filters.evaluate(filter).count(),
            None => self.docs.len(),
        };
        Ok(QueryPlan::for_query(
            self.docs.len(),
            filter_matches,
            query.filter.is_some(),
            query.vector.is_some() && query.text.is_some(),
        ))
    }

    pub fn search(&mut self, query: &SearchQuery) -> Result<Vec<SearchHit>> {
        Ok(self.search_with_plan(query)?.0)
    }

    pub fn search_with_plan(&mut self, query: &SearchQuery) -> Result<(Vec<SearchHit>, QueryPlan)> {
        Self::validate_query(query)?;
        self.ensure_built()?;
        let has_filter = query.filter.is_some();
        let bitset = query
            .filter
            .as_ref()
            .map(|filter| self.filters.evaluate(filter));
        let filter_matches = bitset
            .as_ref()
            .map(|bits| bits.count())
            .unwrap_or(self.docs.len());
        let mut plan = QueryPlan::for_query(
            self.docs.len(),
            filter_matches,
            has_filter,
            query.vector.is_some() && query.text.is_some(),
        );
        if query.limit == 0 || self.docs.is_empty() || filter_matches == 0 {
            return Ok((Vec::new(), plan));
        }

        match plan.strategy {
            QueryStrategy::FilterFirst => {
                let allowed = self.allowed_ids(bitset.as_ref().expect("filter present"));
                let hits = self.execute_query(query, Some(&allowed), query.limit)?;
                Ok((hits, plan))
            }
            QueryStrategy::SearchFirst => {
                let Some(filter_bits) = bitset.as_ref() else {
                    let hits = self.execute_query(query, None, query.limit)?;
                    return Ok((hits, plan));
                };
                let fetch = query
                    .limit
                    .saturating_mul(plan.oversample)
                    .max(query.limit);
                let mut hits = self.execute_query(query, None, fetch)?;
                hits.retain(|hit| {
                    self.filters
                        .id_position(&hit.id)
                        .is_some_and(|pos| filter_bits.contains(pos))
                });
                if hits.len() >= query.limit {
                    hits.truncate(query.limit);
                    return Ok((hits, plan));
                }
                let allowed = self.allowed_ids(filter_bits);
                let hits = self.execute_query(query, Some(&allowed), query.limit)?;
                plan.fallback = true;
                Ok((hits, plan))
            }
        }
    }

    fn allowed_ids(&self, bits: &Bitset) -> BTreeSet<String> {
        bits.iter()
            .filter_map(|pos| self.filters.doc_ids().get(pos).cloned())
            .collect()
    }

    fn execute_query(
        &self,
        query: &SearchQuery,
        allowed: Option<&BTreeSet<String>>,
        limit: usize,
    ) -> Result<Vec<SearchHit>> {
        match (&query.vector, &query.text) {
            (Some(vector), None) => {
                let results = match &self.graph {
                    Some(graph) => graph.search(vector, limit, allowed)?,
                    None => self.vectors.search(vector, limit, allowed)?,
                };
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
                let results = match allowed {
                    Some(set) => self.bm25.search(text, Some(&|id| set.contains(id))),
                    None => self.bm25.search(text, None),
                };
                Ok(results
                    .into_iter()
                    .take(limit)
                    .map(|(id, score)| SearchHit {
                        id,
                        score,
                        vector_score: None,
                        text_score: Some(score),
                    })
                    .collect())
            }
            (Some(vector), Some(text)) => {
                let fetch = limit.max(1);
                let vec_results = match &self.graph {
                    Some(graph) => graph.search(vector, fetch, allowed)?,
                    None => self.vectors.search(vector, fetch, allowed)?,
                };
                let mut text_results = match allowed {
                    Some(set) => self.bm25.search(text, Some(&|id| set.contains(id))),
                    None => self.bm25.search(text, None),
                };
                text_results.truncate(fetch);
                Ok(fuse(&query.hybrid, vec_results, text_results, limit))
            }
            (None, None) => unreachable!("validated by caller"),
        }
    }

    /// Regular expression query over document text, using the bitmap filter index.
    pub fn search_regex(&mut self, query: &RegexQuery) -> Result<Vec<SearchHit>> {
        if let Some(filter) = &query.filter {
            filter.validate()?;
        }
        let regex = Regex::compile_with(&query.pattern, query.case_insensitive)?;
        self.ensure_built()?;
        if query.limit == 0 || self.docs.is_empty() {
            return Ok(Vec::new());
        }
        let bitset = match &query.filter {
            Some(filter) => {
                let bits = self.filters.evaluate(filter);
                if bits.is_empty() {
                    return Ok(Vec::new());
                }
                Some(bits)
            }
            None => None,
        };
        let mut hits = Vec::new();
        for (id, doc) in &self.docs {
            if let Some(bits) = &bitset {
                let Some(pos) = self.filters.id_position(id) else {
                    continue;
                };
                if !bits.contains(pos) {
                    continue;
                }
            }
            if doc.text.as_deref().is_some_and(|text| regex.is_match(text)) {
                hits.push(SearchHit {
                    id: id.clone(),
                    score: 1.0,
                    vector_score: None,
                    text_score: Some(1.0),
                });
            }
        }
        hits.sort_by(|a, b| b.score.total_cmp(&a.score).then_with(|| a.id.cmp(&b.id)));
        hits.truncate(query.limit);
        Ok(hits)
    }

    /// Counts terms or fixed-width numeric range facets over filtered documents.
    pub fn facets(
        &mut self,
        filter: Option<&Filter>,
        requests: &[FacetRequest],
    ) -> Result<Vec<FacetResult>> {
        self.facets_scoped(filter, None, requests)
    }

    /// Facet counting restricted to an optional set of allowed document ids (e.g. RLS).
    pub fn facets_scoped(
        &mut self,
        filter: Option<&Filter>,
        allowed_ids: Option<&BTreeSet<String>>,
        requests: &[FacetRequest],
    ) -> Result<Vec<FacetResult>> {
        if let Some(filter) = filter {
            filter.validate()?;
        }
        for request in requests {
            request.validate()?;
        }
        self.ensure_built()?;
        let matched: Vec<&Document> = match filter {
            Some(filter) => {
                let bits = self.filters.evaluate(filter);
                bits.iter()
                    .filter_map(|pos| {
                        let id = self.filters.doc_ids().get(pos)?;
                        if allowed_ids.is_some_and(|allowed| !allowed.contains(id)) {
                            return None;
                        }
                        self.docs.get(id)
                    })
                    .collect()
            }
            None => self
                .docs
                .iter()
                .filter(|(id, _)| allowed_ids.map_or(true, |allowed| allowed.contains(*id)))
                .map(|(_, doc)| doc)
                .collect(),
        };
        let mut results = Vec::with_capacity(requests.len());
        for request in requests {
            let buckets = match request {
                FacetRequest::Terms { column, limit } => {
                    let mut counts: BTreeMap<Value, usize> = BTreeMap::new();
                    for doc in &matched {
                        if let Some(value) = doc.attributes.get(column) {
                            if !value.is_null() {
                                *counts.entry(value.clone()).or_insert(0) += 1;
                            }
                        }
                    }
                    let mut entries: Vec<(Value, usize)> = counts.into_iter().collect();
                    entries.sort_by(|a, b| {
                        b.1.cmp(&a.1)
                            .then_with(|| cmp_value(&a.0, &b.0))
                    });
                    entries.truncate(*limit);
                    entries
                        .into_iter()
                        .map(|(key, count)| FacetBucket { key, count })
                        .collect()
                }
                FacetRequest::Range {
                    column,
                    start,
                    end,
                    width,
                } => {
                    let bucket_count = ((*end - *start) / *width).ceil() as usize;
                    let mut counts = vec![0usize; bucket_count];
                    for doc in &matched {
                        let Some(value) = doc.attributes.get(column) else {
                            continue;
                        };
                        let v = match value {
                            Value::Int(v) => *v as f64,
                            Value::Float(v) => *v,
                            _ => continue,
                        };
                        if !v.is_finite() || v < *start || v >= *end {
                            continue;
                        }
                        let mut idx = ((v - *start) / *width).floor() as usize;
                        if idx >= bucket_count {
                            idx = bucket_count - 1;
                        }
                        counts[idx] += 1;
                    }
                    counts
                        .into_iter()
                        .enumerate()
                        .map(|(i, count)| {
                            let lower = *start + i as f64 * *width;
                            let upper = (*start + (i + 1) as f64 * *width).min(*end);
                            FacetBucket {
                                key: Value::Text(format!("[{lower}, {upper})")),
                                count,
                            }
                        })
                        .collect()
                }
            };
            results.push(FacetResult {
                column: request.column().to_string(),
                buckets,
            });
        }
        Ok(results)
    }

    /// Text query with phrase, prefix, substring, boost, and AND options.
    pub fn search_text_advanced(
        &mut self,
        query: &TextQuery,
        filter: Option<&Filter>,
        limit: usize,
    ) -> Result<Vec<SearchHit>> {
        query.validate()?;
        self.ensure_built()?;
        if limit == 0 || self.docs.is_empty() {
            return Ok(Vec::new());
        }
        let allowed = match filter {
            Some(filter) => {
                let bits = self.filters.evaluate(filter);
                if bits.is_empty() {
                    return Ok(Vec::new());
                }
                Some(self.allowed_ids(&bits))
            }
            None => None,
        };
        let results = match &allowed {
            Some(set) => self
                .bm25
                .search_advanced(query, Some(&|id| set.contains(id)))?,
            None => self.bm25.search_advanced(query, None)?,
        };
        Ok(results
            .into_iter()
            .take(limit)
            .map(|(id, score)| SearchHit {
                id,
                score,
                vector_score: None,
                text_score: Some(score),
            })
            .collect())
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
