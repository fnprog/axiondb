//! Inverted index, BM25 scoring, and advanced phrase/prefix/substring text queries.

use std::collections::{BTreeMap, BTreeSet};

use crate::tokenize::tokenize;
use crate::types::{Bm25Params, Document, Result, SearchError};

#[derive(Debug, Clone, PartialEq)]
pub struct TextQuery {
    pub text: Option<String>,
    pub phrases: Vec<String>,
    pub prefixes: Vec<String>,
    pub substrings: Vec<String>,
    pub term_boosts: BTreeMap<String, f64>,
    pub phrase_boost: f64,
    pub prefix_boost: f64,
    pub substring_boost: f64,
    pub require_all: bool,
}

impl Default for TextQuery {
    fn default() -> Self {
        Self {
            text: None,
            phrases: Vec::new(),
            prefixes: Vec::new(),
            substrings: Vec::new(),
            term_boosts: BTreeMap::new(),
            phrase_boost: 1.0,
            prefix_boost: 1.0,
            substring_boost: 1.0,
            require_all: false,
        }
    }
}

impl TextQuery {
    pub fn new(text: impl Into<String>) -> Self {
        Self {
            text: Some(text.into()),
            ..Self::default()
        }
    }

    pub fn phrase(mut self, phrase: impl Into<String>) -> Self {
        self.phrases.push(phrase.into());
        self
    }

    pub fn prefix(mut self, prefix: impl Into<String>) -> Self {
        self.prefixes.push(prefix.into());
        self
    }

    pub fn substring(mut self, substring: impl Into<String>) -> Self {
        self.substrings.push(substring.into());
        self
    }

    pub fn boost_term(mut self, term: impl Into<String>, boost: f64) -> Self {
        self.term_boosts.insert(term.into(), boost);
        self
    }

    pub fn phrase_boost(mut self, boost: f64) -> Self {
        self.phrase_boost = boost;
        self
    }

    pub fn prefix_boost(mut self, boost: f64) -> Self {
        self.prefix_boost = boost;
        self
    }

    pub fn substring_boost(mut self, boost: f64) -> Self {
        self.substring_boost = boost;
        self
    }

    pub fn require_all(mut self, require_all: bool) -> Self {
        self.require_all = require_all;
        self
    }

    pub fn validate(&self) -> Result<()> {
        if !self.phrase_boost.is_finite() || self.phrase_boost < 0.0 {
            return Err(SearchError::InvalidQuery(
                "phrase boost must be finite and non-negative".to_string(),
            ));
        }
        if !self.prefix_boost.is_finite() || self.prefix_boost < 0.0 {
            return Err(SearchError::InvalidQuery(
                "prefix boost must be finite and non-negative".to_string(),
            ));
        }
        if !self.substring_boost.is_finite() || self.substring_boost < 0.0 {
            return Err(SearchError::InvalidQuery(
                "substring boost must be finite and non-negative".to_string(),
            ));
        }
        for (term, boost) in &self.term_boosts {
            if !boost.is_finite() || *boost < 0.0 {
                return Err(SearchError::InvalidQuery(format!(
                    "boost for term '{term}' must be finite and non-negative"
                )));
            }
        }
        for phrase in &self.phrases {
            if tokenize(phrase).is_empty() {
                return Err(SearchError::InvalidQuery(
                    "phrase must contain at least one token".to_string(),
                ));
            }
        }
        for prefix in &self.prefixes {
            if prefix.trim().is_empty() {
                return Err(SearchError::InvalidQuery(
                    "prefix must not be empty".to_string(),
                ));
            }
        }
        for substring in &self.substrings {
            if substring.is_empty() {
                return Err(SearchError::InvalidQuery(
                    "substring must not be empty".to_string(),
                ));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Bm25Index {
    params: Bm25Params,
    /// term -> doc id -> term frequency
    postings: BTreeMap<String, BTreeMap<String, u32>>,
    /// term -> doc id -> token positions
    positions: BTreeMap<String, BTreeMap<String, Vec<u32>>>,
    doc_lens: BTreeMap<String, usize>,
    /// Lowercased document text for substring verification.
    texts: BTreeMap<String, String>,
    /// Character trigram -> documents containing it.
    trigrams: BTreeMap<String, BTreeSet<String>>,
    total_doc_len: u64,
    doc_count: usize,
}

impl Bm25Index {
    pub fn build(docs: &BTreeMap<String, Document>, params: Bm25Params) -> Self {
        let mut postings: BTreeMap<String, BTreeMap<String, u32>> = BTreeMap::new();
        let mut positions: BTreeMap<String, BTreeMap<String, Vec<u32>>> = BTreeMap::new();
        let mut doc_lens = BTreeMap::new();
        let mut texts = BTreeMap::new();
        let mut trigrams: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        let mut total_doc_len = 0u64;
        let mut doc_count = 0usize;

        for (id, doc) in docs {
            let Some(text) = &doc.text else {
                continue;
            };
            let tokens = tokenize(text);
            doc_count += 1;
            total_doc_len += tokens.len() as u64;
            doc_lens.insert(id.clone(), tokens.len());
            let lowered = text.to_lowercase();
            let chars: Vec<char> = lowered.chars().collect();
            if chars.len() >= 3 {
                for window in chars.windows(3) {
                    let key: String = window.iter().collect();
                    trigrams.entry(key).or_default().insert(id.clone());
                }
            }
            texts.insert(id.clone(), lowered);
            for (pos, term) in tokens.into_iter().enumerate() {
                *postings
                    .entry(term.clone())
                    .or_default()
                    .entry(id.clone())
                    .or_insert(0) += 1;
                positions
                    .entry(term)
                    .or_default()
                    .entry(id.clone())
                    .or_default()
                    .push(pos as u32);
            }
        }

        Self {
            params,
            postings,
            positions,
            doc_lens,
            texts,
            trigrams,
            total_doc_len,
            doc_count,
        }
    }

    pub fn doc_count(&self) -> usize {
        self.doc_count
    }

    pub fn term_count(&self) -> usize {
        self.postings.len()
    }

    fn idf(&self, df: f64) -> f64 {
        (1.0 + (self.doc_count as f64 - df + 0.5) / (df + 0.5)).ln()
    }

    fn contribution(&self, idf: f64, tf: u32, doc_len: usize, avgdl: f64) -> f64 {
        let tf_f = tf as f64;
        let norm = self.params.k1 * (1.0 - self.params.b + self.params.b * doc_len as f64 / avgdl);
        idf * (tf_f * (self.params.k1 + 1.0)) / (tf_f + norm)
    }

    /// Returns `(doc_id, score)` sorted by descending score then ascending id.
    pub fn search(&self, query: &str, filter: Option<&dyn Fn(&str) -> bool>) -> Vec<(String, f64)> {
        if self.doc_count == 0 || self.total_doc_len == 0 {
            return Vec::new();
        }
        let query_terms: BTreeSet<String> = tokenize(query).into_iter().collect();
        if query_terms.is_empty() {
            return Vec::new();
        }
        let avgdl = self.total_doc_len as f64 / self.doc_count as f64;
        let mut scores: BTreeMap<String, f64> = BTreeMap::new();

        for term in query_terms {
            let Some(postings) = self.postings.get(&term) else {
                continue;
            };
            let idf = self.idf(postings.len() as f64);
            for (doc_id, tf) in postings {
                if filter.is_some_and(|allow| !allow(doc_id)) {
                    continue;
                }
                let dl = self.doc_lens.get(doc_id).copied().unwrap_or(0);
                let contribution = self.contribution(idf, *tf, dl, avgdl);
                *scores.entry(doc_id.clone()).or_insert(0.0) += contribution;
            }
        }

        let mut results: Vec<(String, f64)> = scores.into_iter().collect();
        results.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        results
    }

    fn intersect_required(
        required: &mut Option<BTreeSet<String>>,
        matched: BTreeSet<String>,
    ) {
        match required {
            None => *required = Some(matched),
            Some(current) => {
                current.retain(|id| matched.contains(id));
            }
        }
    }

    fn phrase_matches(&self, doc_id: &str, terms: &[String]) -> bool {
        if terms.is_empty() {
            return false;
        }
        let Some(first_positions) = self
            .positions
            .get(&terms[0])
            .and_then(|docs| docs.get(doc_id))
        else {
            return false;
        };
        'outer: for &start in first_positions {
            for (offset, term) in terms.iter().enumerate().skip(1) {
                let found = self
                    .positions
                    .get(term)
                    .and_then(|docs| docs.get(doc_id))
                    .is_some_and(|ps| {
                        ps.binary_search(&(start + offset as u32)).is_ok()
                    });
                if !found {
                    continue 'outer;
                }
            }
            return true;
        }
        false
    }

    fn trigram_candidates(&self, needle: &str) -> BTreeSet<String> {
        let chars: Vec<char> = needle.chars().collect();
        if chars.len() < 3 {
            return self.texts.keys().cloned().collect();
        }
        let mut candidates: Option<BTreeSet<String>> = None;
        for window in chars.windows(3) {
            let key: String = window.iter().collect();
            let Some(docs) = self.trigrams.get(&key) else {
                return BTreeSet::new();
            };
            candidates = Some(match candidates {
                None => docs.clone(),
                Some(prev) => prev.intersection(docs).cloned().collect(),
            });
        }
        candidates.unwrap_or_default()
    }

    /// Advanced BM25 query with phrase, prefix, substring, boosts, and optional AND semantics.
    pub fn search_advanced(
        &self,
        query: &TextQuery,
        filter: Option<&dyn Fn(&str) -> bool>,
    ) -> Result<Vec<(String, f64)>> {
        query.validate()?;
        if self.doc_count == 0 || self.total_doc_len == 0 {
            return Ok(Vec::new());
        }
        let avgdl = self.total_doc_len as f64 / self.doc_count as f64;
        let allowed = |id: &str| filter.map_or(true, |allow| allow(id));
        let mut scores: BTreeMap<String, f64> = BTreeMap::new();
        let mut required: Option<BTreeSet<String>> = None;
        let mut has_requirement = false;

        if let Some(text) = &query.text {
            let terms: BTreeSet<String> = tokenize(text).into_iter().collect();
            for term in terms {
                has_requirement = true;
                let Some(postings) = self.postings.get(&term) else {
                    Self::intersect_required(&mut required, BTreeSet::new());
                    continue;
                };
                let idf = self.idf(postings.len() as f64);
                let weight = query.term_boosts.get(&term).copied().unwrap_or(1.0);
                let mut matched = BTreeSet::new();
                for (doc_id, tf) in postings {
                    if !allowed(doc_id) {
                        continue;
                    }
                    matched.insert(doc_id.clone());
                    let dl = self.doc_lens.get(doc_id).copied().unwrap_or(0);
                    let score = self.contribution(idf, *tf, dl, avgdl) * weight;
                    *scores.entry(doc_id.clone()).or_insert(0.0) += score;
                }
                Self::intersect_required(&mut required, matched);
            }
        }

        for phrase in &query.phrases {
            has_requirement = true;
            let terms = tokenize(phrase);
            let Some(first_postings) = self.postings.get(&terms[0]) else {
                Self::intersect_required(&mut required, BTreeSet::new());
                continue;
            };
            let idf_sum: f64 = terms
                .iter()
                .map(|t| {
                    self.postings
                        .get(t)
                        .map(|p| self.idf(p.len() as f64))
                        .unwrap_or(0.0)
                })
                .sum();
            let mut matched = BTreeSet::new();
            for doc_id in first_postings.keys() {
                if !allowed(doc_id) {
                    continue;
                }
                if self.phrase_matches(doc_id, &terms) {
                    matched.insert(doc_id.clone());
                    *scores.entry(doc_id.clone()).or_insert(0.0) +=
                        query.phrase_boost * idf_sum;
                }
            }
            Self::intersect_required(&mut required, matched);
        }

        for prefix in &query.prefixes {
            has_requirement = true;
            let normalized = prefix.to_lowercase();
            let mut matched = BTreeSet::new();
            for (term, postings) in self.postings.range(normalized.clone()..) {
                if !term.starts_with(&normalized) {
                    break;
                }
                let idf = self.idf(postings.len() as f64);
                for (doc_id, tf) in postings {
                    if !allowed(doc_id) {
                        continue;
                    }
                    matched.insert(doc_id.clone());
                    let dl = self.doc_lens.get(doc_id).copied().unwrap_or(0);
                    let score = self.contribution(idf, *tf, dl, avgdl)
                        * query.prefix_boost;
                    *scores.entry(doc_id.clone()).or_insert(0.0) += score;
                }
            }
            Self::intersect_required(&mut required, matched);
        }

        for substring in &query.substrings {
            has_requirement = true;
            let normalized = substring.to_lowercase();
            let candidates = self.trigram_candidates(&normalized);
            let mut matched = BTreeSet::new();
            for doc_id in candidates {
                if !allowed(&doc_id) {
                    continue;
                }
                let Some(text) = self.texts.get(&doc_id) else {
                    continue;
                };
                if text.contains(&normalized) {
                    let occurrences = text.matches(&normalized).count() as f64;
                    matched.insert(doc_id.clone());
                    *scores.entry(doc_id.clone()).or_insert(0.0) +=
                        query.substring_boost * (1.0 + occurrences).ln();
                }
            }
            Self::intersect_required(&mut required, matched);
        }

        if has_requirement {
            if query.require_all {
                let required = required.unwrap_or_default();
                scores.retain(|id, _| required.contains(id));
            }
        } else {
            return Ok(Vec::new());
        }

        let mut results: Vec<(String, f64)> = scores.into_iter().collect();
        results.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        Ok(results)
    }
}
