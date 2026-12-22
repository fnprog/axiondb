//! Inverted index and BM25 full-text scoring.

use std::collections::{BTreeMap, BTreeSet};

use crate::tokenize::tokenize;
use crate::types::{Bm25Params, Document};

#[derive(Debug, Clone, PartialEq)]
pub struct Bm25Index {
    params: Bm25Params,
    /// term -> doc id -> term frequency
    postings: BTreeMap<String, BTreeMap<String, u32>>,
    doc_lens: BTreeMap<String, usize>,
    total_doc_len: u64,
    doc_count: usize,
}

impl Bm25Index {
    pub fn build(docs: &BTreeMap<String, Document>, params: Bm25Params) -> Self {
        let mut postings: BTreeMap<String, BTreeMap<String, u32>> = BTreeMap::new();
        let mut doc_lens = BTreeMap::new();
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
            for term in tokens {
                *postings
                    .entry(term)
                    .or_default()
                    .entry(id.clone())
                    .or_insert(0) += 1;
            }
        }

        Self {
            params,
            postings,
            doc_lens,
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
            let df = postings.len() as f64;
            let idf = (1.0 + (self.doc_count as f64 - df + 0.5) / (df + 0.5)).ln();
            for (doc_id, tf) in postings {
                if filter.is_some_and(|allow| !allow(doc_id)) {
                    continue;
                }
                let dl = self.doc_lens.get(doc_id).copied().unwrap_or(0) as f64;
                let tf_f = *tf as f64;
                let norm = self.params.k1 * (1.0 - self.params.b + self.params.b * dl / avgdl);
                let contribution = idf * (tf_f * (self.params.k1 + 1.0)) / (tf_f + norm);
                *scores.entry(doc_id.clone()).or_insert(0.0) += contribution;
            }
        }

        let mut results: Vec<(String, f64)> = scores.into_iter().collect();
        results.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        results
    }
}
